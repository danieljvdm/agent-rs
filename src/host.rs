//! A bounded resident scheduler over any [`DurableStore`]. Durable discovery is authoritative;
//! notifications only reduce latency. Call `shutdown().await` before releasing resources.
use crate::types::now_ms;
use crate::{
    Agent, Checkpoint, CheckpointPosition, DurableStore, Error, ErrorDetail, ProgressEvent,
    Resolution, Result, RunControl, RunId, RunState, RunUpdate,
};
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

/// How a [`Host`] schedules runs. Start from [`HostOptions::default`] and change what differs:
///
/// ```
/// # use std::time::Duration;
/// # use agent_rs::HostOptions;
/// let options = HostOptions::default()
///     .with_max_concurrent_runs(4)
///     .with_poll_interval(Duration::from_millis(50));
/// ```
#[derive(Clone)]
#[must_use]
#[non_exhaustive]
pub struct HostOptions {
    /// Runs driven at once, 1..=1024. A run waiting for approval, input or a timer holds no
    /// slot. Default 16.
    pub max_concurrent_runs: usize,
    /// How often the host asks its store for due runs. Submissions and updates made through the
    /// host wake it at once; the interval bounds how late a timer wait, or a change made
    /// directly in the store, is noticed. Nonzero. Default 100 ms.
    pub poll_interval: Duration,
    /// Progress events of every run this host drives; each event names its run. Delivery is best
    /// effort, as for [`RunControl::events`]. Default none.
    pub events: Option<mpsc::Sender<ProgressEvent>>,
}
impl Default for HostOptions {
    fn default() -> Self {
        Self {
            max_concurrent_runs: 16,
            poll_interval: Duration::from_millis(100),
            events: None,
        }
    }
}
impl HostOptions {
    /// Sets [`max_concurrent_runs`](Self::max_concurrent_runs).
    pub fn with_max_concurrent_runs(mut self, runs: usize) -> Self {
        self.max_concurrent_runs = runs;
        self
    }
    /// Sets [`poll_interval`](Self::poll_interval).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }
    /// Sends progress events to `events`; see [`events`](Self::events).
    pub fn with_events(mut self, events: mpsc::Sender<ProgressEvent>) -> Self {
        self.events = Some(events);
        self
    }
}
/// Commits through the host's store. The wrapper lets an unsized store reach the engine's
/// `&dyn Checkpoint`, which a generic parameter cannot upcast to directly.
struct StoreCheckpoint<'a, S: ?Sized>(&'a S);
#[async_trait]
impl<S: DurableStore + ?Sized> Checkpoint for StoreCheckpoint<'_, S> {
    async fn commit(&self, state: &RunState) -> Result<crate::CommitOutcome> {
        self.0.commit(state).await
    }
}

enum ShutdownError {
    Stopped(Arc<Error>),
    TaskFailed(Arc<tokio::task::JoinError>),
}
enum HostTask {
    Running(JoinHandle<std::result::Result<(), Arc<Error>>>),
    Finished(std::result::Result<(), ShutdownError>),
}

/// Ensures an unwinding scheduler panic immediately marks the host unhealthy instead of leaving
/// `health()` and `submit()` reporting healthy until `shutdown()` joins the task.
struct ExitGuard {
    completed: bool,
    fatal_error: Arc<Mutex<Option<Arc<Error>>>>,
    shutdown: CancellationToken,
}
impl Drop for ExitGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut slot = self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.get_or_insert_with(|| Arc::new(Error::storage("host scheduler task failed")));
            self.shutdown.cancel();
        }
    }
}

/// The resident host for one store. With a concrete `S`, store-specific extensions can add
/// host methods through `impl<S: DurableStore + Extension> Host<S>`, and `host.store()`
/// reaches the store's own API. `Host<dyn DurableStore>` selects storage at run time.
#[must_use = "dropping a Host requests shutdown without awaiting cleanup; call shutdown().await"]
pub struct Host<S: DurableStore + ?Sized> {
    store: Arc<S>,
    agents: Arc<HashMap<String, Agent>>,
    shutdown: CancellationToken,
    notify: Arc<Notify>,
    running: Arc<Mutex<HashMap<RunId, CancellationToken>>>,
    /// Why the scheduler stopped, shared by `health` and `shutdown`.
    fatal_error: Arc<Mutex<Option<Arc<Error>>>>,
    task: HostTask,
}
/// The scheduler stopped because of `cause`.
fn host_stopped(cause: Arc<Error>) -> Error {
    Error::Storage(ErrorDetail::caused_by("host stopped", cause))
}
impl<S: DurableStore + ?Sized + 'static> Host<S> {
    /// Host one agent, of any input and output types.
    ///
    /// Requires a Tokio runtime with timers enabled (`enable_time`).
    pub fn start<I, O>(store: Arc<S>, agent: Agent<I, O>, options: HostOptions) -> Result<Self> {
        Self::start_agents(store, [agent.erased()], options)
    }
    /// Host several agents over one store, erased with [`Agent::erased`] when their types
    /// differ. Each claimed run executes with the agent whose ID it recorded at acceptance; a run whose agent is not registered here keeps a visible
    /// `Incompatible` error until a host with that agent retries it.
    ///
    /// Requires a Tokio runtime with timers enabled (`enable_time`).
    pub fn start_agents(
        store: Arc<S>,
        agents: impl IntoIterator<Item = Agent>,
        options: HostOptions,
    ) -> Result<Self> {
        if options.max_concurrent_runs == 0
            || options.max_concurrent_runs > 1024
            || options.poll_interval.is_zero()
        {
            return Err(Error::config(
                "host requires 1..=1024 run workers and a nonzero discovery interval",
            ));
        }
        let mut registered = HashMap::new();
        for agent in agents {
            if registered.insert(agent.id().to_owned(), agent).is_some() {
                return Err(Error::config("host agent IDs must be unique"));
            }
        }
        if registered.is_empty() {
            return Err(Error::config("host requires at least one agent"));
        }
        let agents = Arc::new(registered);
        let lease = store.lease()?;
        let shutdown = CancellationToken::new();
        let notify = Arc::new(Notify::new());
        let running = Arc::new(Mutex::new(HashMap::new()));
        let fatal_error = Arc::new(Mutex::new(None));
        let task = {
            let store = store.clone();
            let agents = agents.clone();
            let shutdown = shutdown.clone();
            let notify = notify.clone();
            let running = running.clone();
            let fatal_error = fatal_error.clone();
            crate::telemetry::spawn(async move {
                let _lease = lease;
                let mut guard = ExitGuard {
                    completed: false,
                    fatal_error: fatal_error.clone(),
                    shutdown: shutdown.clone(),
                };
                let result = schedule(store, agents, options, shutdown, notify, running)
                    .await
                    .map_err(|error| {
                        let error = Arc::new(error);
                        *fatal_error
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.clone());
                        error
                    });
                guard.completed = true;
                result
            })
        };
        Ok(Self {
            store,
            agents,
            shutdown,
            notify,
            running,
            fatal_error,
            task: HostTask::Running(task),
        })
    }
    /// The store the host runs over, for its own API and for reading runs and history.
    pub fn store(&self) -> &Arc<S> {
        &self.store
    }
    /// Fails with [`Error::Storage`] "host stopped", caused by the error that stopped the
    /// scheduler, or with [`Error::Interrupted`] once the host is shutting down.
    pub fn health(&self) -> Result<()> {
        if let Some(error) = self
            .fatal_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            return Err(host_stopped(error.clone()));
        }
        if self.shutdown.is_cancelled() {
            return Err(Error::Interrupted);
        }
        if let HostTask::Running(handle) = &self.task
            && handle.is_finished()
        {
            return Err(host_stopped(Arc::new(Error::storage(
                "host scheduler stopped unexpectedly",
            ))));
        }
        Ok(())
    }
    /// Submit to the host's only agent. A host with several agents requires `submit_to`.
    pub async fn submit(
        &self,
        conversation: &str,
        key: &str,
        input: serde_json::Value,
        expires_at_ms: Option<u64>,
    ) -> Result<RunId> {
        let mut agents = self.agents.values();
        let (Some(agent), None) = (agents.next(), agents.next()) else {
            return Err(Error::input(
                "host has several agents; submit with submit_to",
            ));
        };
        self.accept(agent, conversation, key, input, expires_at_ms)
            .await
    }
    /// Submit to the registered agent with ID `agent_id`.
    pub async fn submit_to(
        &self,
        agent_id: &str,
        conversation: &str,
        key: &str,
        input: serde_json::Value,
        expires_at_ms: Option<u64>,
    ) -> Result<RunId> {
        let agent = self
            .agents
            .get(agent_id)
            .ok_or_else(|| Error::input(format!("agent {agent_id} is not registered")))?;
        self.accept(agent, conversation, key, input, expires_at_ms)
            .await
    }
    async fn accept(
        &self,
        agent: &Agent,
        conversation: &str,
        key: &str,
        input: serde_json::Value,
        expires_at_ms: Option<u64>,
    ) -> Result<RunId> {
        self.health()?;
        let id = self
            .store
            .accept(agent, conversation, key, input, expires_at_ms)
            .await?;
        self.notify.notify_one();
        Ok(id)
    }
    /// The registered agents and a wake of the scheduler, for store extensions that admit runs
    /// on the host's behalf (automations). Wake after committing, as `accept` does.
    pub(crate) fn agents(&self) -> impl Iterator<Item = &Agent> {
        self.agents.values()
    }
    pub(crate) fn wake(&self) {
        self.notify.notify_one();
    }
    /// The run's authoritative state, settled or not; [`Error::NotFound`] for an unknown ID.
    pub async fn status(&self, id: RunId) -> Result<RunState> {
        self.store.status(id).await
    }
    /// Answers the wait of call `call_id` durably, as [`RunState::resolve`] does in memory, and
    /// wakes the host to drive the run again. Fails with [`Error::NotWaiting`] if that call does
    /// not wait for this kind of answer.
    pub async fn resolve(&self, id: RunId, call_id: &str, resolution: Resolution) -> Result<()> {
        self.store.resolve(id, call_id, resolution).await?;
        self.notify.notify_one();
        Ok(())
    }
    /// Answers the wait of call `call_id` of the child `child_id` of run `id`, durably and under
    /// the run's fence, as [`RunState::resolve_child`] does in memory, and wakes the host to
    /// drive the run again. Siblings stay as they are.
    pub async fn resolve_child(
        &self,
        id: RunId,
        child_id: RunId,
        call_id: &str,
        resolution: Resolution,
    ) -> Result<()> {
        let update = RunUpdate::ResolveChild {
            child_id,
            call_id: call_id.to_owned(),
            resolution,
        };
        self.store.update(id, update).await?;
        self.notify.notify_one();
        Ok(())
    }
    /// Requests cancellation durably and interrupts the run if it is executing; it settles as
    /// [`Settlement::Cancelled`](crate::Settlement::Cancelled). A settled run is unchanged.
    pub async fn cancel(&self, id: RunId) -> Result<()> {
        // Persist first. A running worker's next commit will be fenced even if its token
        // notification is delayed, or it completes before this method observes the map.
        self.store.request_cancel(id).await?;
        if let Some(cancel) = self.running.lock().expect("running map lock").get(&id) {
            cancel.cancel();
        }
        self.notify.notify_one();
        Ok(())
    }
    /// Clears the error recorded for the run (see [`Error::needs_retry`]), once its cause is
    /// repaired, so the host drives it again. A settled run is [`Error::Stale`].
    pub async fn retry(&self, id: RunId) -> Result<()> {
        self.store.retry(id).await?;
        self.notify.notify_one();
        Ok(())
    }
    /// Stop admission and ask active operations to clean up. Accepted work is retained,
    /// and all owned execution tasks are joined before returning. This is not cancellation.
    /// Cancel-safe and idempotent: if a pending `shutdown` future is dropped, awaiting
    /// `shutdown` again joins the same scheduler task and reports the same outcome.
    /// Fails as [`health`](Self::health) does if an error had stopped the scheduler.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.shutdown.cancel();
        if let HostTask::Running(handle) = &mut self.task {
            let outcome = match handle.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(ShutdownError::Stopped(error)),
                Err(error) => Err(ShutdownError::TaskFailed(Arc::new(error))),
            };
            self.task = HostTask::Finished(outcome);
        }
        match &self.task {
            HostTask::Finished(Ok(())) => Ok(()),
            HostTask::Finished(Err(ShutdownError::Stopped(error))) => {
                Err(host_stopped(error.clone()))
            }
            HostTask::Finished(Err(ShutdownError::TaskFailed(error))) => Err(Error::Storage(
                ErrorDetail::caused_by("host task failed", error.clone()),
            )),
            HostTask::Running(_) => unreachable!("joined above"),
        }
    }
}
impl<S: DurableStore + ?Sized> Drop for Host<S> {
    fn drop(&mut self) {
        // Rust has no asynchronous Drop. Explicit shutdown is the cleanup completion barrier.
        self.shutdown.cancel();
    }
}
async fn schedule<S: DurableStore + ?Sized + 'static>(
    store: Arc<S>,
    agents: Arc<HashMap<String, Agent>>,
    options: HostOptions,
    shutdown: CancellationToken,
    notify: Arc<Notify>,
    running: Arc<Mutex<HashMap<RunId, CancellationToken>>>,
) -> Result<()> {
    let mut tasks = JoinSet::new();
    let mut tick = tokio::time::interval(options.poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut scheduler_error = None;
    let mut recovery_after = None;
    let mut recovery_finished = false;
    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let available = options.max_concurrent_runs.saturating_sub(tasks.len());
        let mut due = Vec::new();
        if !recovery_finished && available > 0 {
            match store.recovery_page(recovery_after, available).await {
                Ok(ids) => {
                    recovery_finished = ids.len() < available;
                    if let Some(last) = ids.last() {
                        recovery_after = Some(*last);
                    }
                    due.extend(ids);
                }
                Err(error) => {
                    scheduler_error = Some(error);
                    shutdown.cancel();
                    break;
                }
            }
        }
        match store.due(now_ms(), options.max_concurrent_runs * 2).await {
            Ok(ids) => due.extend(ids),
            Err(error) => {
                scheduler_error = Some(error);
                shutdown.cancel();
                break;
            }
        }
        for id in due {
            if tasks.len() >= options.max_concurrent_runs || shutdown.is_cancelled() {
                break;
            }
            let cancel = CancellationToken::new();
            {
                let mut map = running.lock().expect("running map lock");
                if map.contains_key(&id) {
                    continue;
                }
                map.insert(id, cancel.clone());
            }
            let store = store.clone();
            let agents = agents.clone();
            let control = RunControl {
                cancel,
                shutdown: shutdown.clone(),
                events: options.events.clone(),
            };
            let work = async move {
                let mut position = None;
                let result = async {
                    position = Some(store.position(id).await?);
                    let mut state = store.claim(id).await?;
                    position = Some(CheckpointPosition::from(&state));
                    let Some(agent) = agents.get(&state.agent_id) else {
                        return Err(Error::incompatible(format!(
                            "agent {} is not registered with this host",
                            state.agent_id
                        )));
                    };
                    let result = agent
                        .drive(&mut state, &StoreCheckpoint(store.as_ref()), control)
                        .await;
                    position = Some(CheckpointPosition::from(&state));
                    result
                }
                .await;
                (id, position, result)
            };
            crate::telemetry::spawn_in(&mut tasks, work);
        }
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = notify.notified() => (),
            _ = tick.tick() => (),
            joined = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Some(Ok((id, position, result))) => {
                        running.lock().expect("running map lock").remove(&id);
                        if let Err(error) = result
                            && error.needs_retry()
                            && let Some(position) = position
                            && let Err(error) = store.record_error(id, position, error.to_string()).await
                        {
                            scheduler_error = Some(error); shutdown.cancel(); break;
                        }
                    },
                    Some(Err(error)) => {
                        scheduler_error = Some(Error::Storage(ErrorDetail::caused_by("execution task panicked", error)));
                        shutdown.cancel(); break;
                    },
                    None => (),
                }
            }
        }
    }
    // The same stop token reaches every operation. Join rather than abort: engine cleanup
    // runs before its future returns. Uncommitted intent is recovered at the next startup.
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok((id, position, result)) => {
                running.lock().expect("running map lock").remove(&id);
                if let Err(error) = result
                    && error.needs_retry()
                    && let Some(position) = position
                    && let Err(record_error) =
                        store.record_error(id, position, error.to_string()).await
                {
                    scheduler_error.get_or_insert(record_error);
                }
            }
            Err(error) => {
                scheduler_error.get_or_insert_with(|| {
                    Error::Storage(ErrorDetail::caused_by("execution task panicked", error))
                });
            }
        }
    }
    running.lock().expect("running map lock").clear();
    match scheduler_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
