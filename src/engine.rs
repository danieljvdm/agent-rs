use crate::compaction::{self, ContextWindow};
use crate::context::{
    PriorContext, Sizes, assemble, compacted, encoded_len, pins, select_history, suffix_sizes,
};
use crate::skill::{SkillRuntimeContext, TurnSkills};
use crate::steering::Boundary;
use crate::types::{
    STATE_VERSION, check_json_depth, check_prior_context_envelope, check_response_depth, now_ms,
};
use crate::{
    Authorizer, ContextPolicy, Error, ErrorDetail, Execution, HistoryEntry, Limits, Model,
    ModelConfig, ModelEvent, ModelRequestRef, ModelResponse, Operation, OperationStatus, Phase,
    ProgressEvent, ProgressKind, Result, RetryPolicy, RunId, RunState, Settlement, Skills,
    StopReason, Tool, ToolCall, ToolContext, ToolOutput, ToolResult, ToolSpec, Usage, WaitRequest,
};
use async_trait::async_trait;
use futures::{StreamExt, stream::FuturesUnordered};
use schemars::{JsonSchema, schema_for};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    any::{Any, TypeId},
    collections::{BTreeSet, HashMap, HashSet},
    future::{Future, poll_fn},
    marker::PhantomData,
    pin::pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{sync::mpsc, task::coop, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, field::Empty};

mod subagent;
use crate::telemetry;
use futures::future::Either;
pub use subagent::Subagent;
use subagent::{ChildWindow, Subagents};

type Validator = fn(&Value) -> serde_json::Result<()>;
/// Encodes a run's input. Input that already is a `Value` is moved, not copied.
fn into_json<T: Serialize + 'static>(input: T) -> Result<Value> {
    let mut input = Some(input);
    if let Some(value) = (&mut input as &mut dyn Any).downcast_mut::<Option<Value>>() {
        return Ok(value.take().unwrap_or_default());
    }
    serde_json::to_value(input).map_err(Error::input)
}
/// Checks that `value` deserializes as `T`. `&Value` is a deserializer, so this never copies it,
/// and any JSON is a `Value`, so an untyped agent checks nothing.
fn validate<T: DeserializeOwned + 'static>(value: &Value) -> serde_json::Result<()> {
    if TypeId::of::<T>() == TypeId::of::<Value>() {
        return Ok(());
    }
    T::deserialize(value).map(|_| ())
}

/// An immutable agent definition, built with [`Agent::builder`]. Product policy and clients are
/// supplied by its caller. The definition is shared: cloning an agent increments a reference
/// count.
///
/// `I` and `O` are the input and output types named with [`AgentBuilder::input`] and
/// [`AgentBuilder::output`]. The in-memory [`run`](Self::run) takes an `I` and returns an `O`,
/// so a mismatch does not compile:
///
/// ```
/// # use std::sync::Arc;
/// # use serde_json::json;
/// # use agent_rs::*;
/// # async fn example() -> Result<()> {
/// let model = ScriptedModel::new(vec![ModelResponse::final_output(json!("hi"))]);
/// let agent: Agent<String, String> = Agent::builder("greeter", Arc::new(model))
///     .input::<String>()
///     .output::<String>()
///     .build()?;
/// let reply: String = agent.run(&mut Conversation::default(), "hello").await?;
/// # Ok(()) }
/// ```
///
/// ```compile_fail
/// # use std::sync::Arc;
/// # use agent_rs::*;
/// # async fn example(agent: Agent<String, String>) -> Result<()> {
/// // The input must convert into `String`.
/// let reply: String = agent.run(&mut Conversation::default(), 42_u64).await?;
/// # Ok(()) }
/// ```
///
/// ```compile_fail
/// # use std::sync::Arc;
/// # use agent_rs::*;
/// # async fn example(agent: Agent<String, String>) -> Result<()> {
/// // The output is a `String`.
/// let reply: u64 = agent.run(&mut Conversation::default(), "hello").await?;
/// # Ok(()) }
/// ```
///
/// The plain `Agent`, with both types `Value`, is the erased form: a [`Host`](crate::Host)
/// serves agents of different types side by side, and a [`DurableStore`](crate::DurableStore) accepts JSON input for
/// any of them. [`erased`](Self::erased) converts a typed agent, sharing its definition.
pub struct Agent<I = Value, O = Value> {
    definition: Arc<Definition>,
    types: PhantomData<fn(I) -> O>,
}
impl<I, O> Clone for Agent<I, O> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
            types: PhantomData,
        }
    }
}
/// Everything an agent is, built and checked once and then shared by every run.
struct Definition {
    id: String,
    // Shared with every `ModelRequest` instead of copied into each one.
    instructions: Arc<str>,
    model: Arc<dyn Model>,
    config: Arc<ModelConfig>,
    /// Tools by name. `tool_specs` keeps their declaration order for the model, followed by the
    /// delegation specs of any subagents.
    tools: HashMap<String, Arc<dyn Tool>>,
    tool_specs: Arc<[ToolSpec]>,
    /// Child agents the model calls like tools, if any were configured.
    subagents: Option<Subagents>,
    limits: Limits,
    input_schema: Value,
    output_schema: Arc<Value>,
    validate_input: Validator,
    validate_output: Validator,
    authorizer: Option<Arc<dyn Authorizer>>,
    context_policy: Option<(Arc<dyn ContextPolicy>, usize)>,
    /// The model's context window, if the agent compacts conversations to stay inside it.
    context_window: Option<ContextWindow>,
    /// Agent Skills catalog and deterministic activation rules, if configured.
    skills: Option<Skills>,
    /// Computed once from the fields above by [`Definition::compose_binding`], shared by every
    /// run this agent accepts, and compared with each run `drive` resumes.
    binding: Arc<Value>,
}
impl Agent {
    /// Starts defining an agent with the two parts every agent needs. Everything else has a
    /// default and its own [`AgentBuilder`] method; [`AgentBuilder::build`] checks the whole
    /// definition once.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use agent_rs::*;
    /// # fn main() -> Result<()> {
    /// let agent = Agent::builder("support", Arc::new(ScriptedModel::new(vec![])))
    ///     .instructions("Answer briefly.")
    ///     .limits(Limits::default().with_max_model_calls(8))
    ///     .build()?;
    /// assert_eq!(agent.id(), "support");
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder(id: impl Into<String>, model: Arc<dyn Model>) -> AgentBuilder {
        AgentBuilder {
            id: id.into(),
            instructions: String::new(),
            model,
            config: ModelConfig::default(),
            tools: Vec::new(),
            limits: Limits::default(),
            authorizer: None,
            context_policy: None,
            context_window: None,
            subagents: None,
            skills: None,
            types: PhantomData,
        }
    }
}
impl<I, O> Agent<I, O> {
    /// The ID given to [`Agent::builder`], recorded with every run the agent accepts.
    pub fn id(&self) -> &str {
        &self.definition.id
    }
    /// The limits every run of this agent is accepted with.
    pub fn limits(&self) -> &Limits {
        &self.definition.limits
    }
    /// The durable identity of this definition. Every run it accepts records it, and a stored
    /// run resumes only with an agent whose binding is equal.
    pub fn binding(&self) -> &Value {
        &self.definition.binding
    }
    /// Accepts `input`, retaining the newest entries of `conversation` that fit the context limit
    /// once the agent's [`ContextPolicy`] has replaced any earlier tool results.
    ///
    /// The run is in memory only; drive it with [`drive`](Self::drive). Fails with
    /// [`Error::Input`] for input that does not deserialize as the agent's input type or does not
    /// fit `max_context_bytes`, or a conversation ID outside 1..=1024 bytes, and with
    /// [`Error::Context`] when the conversation's newest entry cannot fit the limit.
    pub fn new_run(
        &self,
        conversation_id: impl Into<String>,
        input: Value,
        conversation: &[HistoryEntry],
        expires_at_ms: Option<u64>,
    ) -> Result<RunState> {
        let run = self.measured_run(conversation_id.into(), input, conversation, expires_at_ms);
        run.map(|(state, _)| state)
    }
    /// [`new_run`](Self::new_run), with the entry sizes it measured.
    fn measured_run(
        &self,
        conversation_id: String,
        input: Value,
        conversation: &[HistoryEntry],
        expires_at_ms: Option<u64>,
    ) -> Result<(RunState, Sizes)> {
        let accepted = self.check_acceptance(conversation_id, input)?;
        let definition = &*self.definition;
        let max_context_bytes = definition.limits.max_context_bytes;
        let suffix = match definition.context_policy {
            // Nothing is replaced, so the suffix is measured in place.
            None => {
                let sizes = suffix_sizes(conversation, max_context_bytes)?;
                Some((&conversation[conversation.len() - sizes.len()..], sizes))
            }
            Some(_) => None,
        };
        let compacted = |entry: &HistoryEntry| matches!(entry, HistoryEntry::Compaction { .. });
        let (prior_context, sizes) =
            if let Some((suffix, sizes)) = suffix.filter(|(kept, _)| !kept.iter().any(compacted)) {
                (suffix.to_vec(), Sizes::accepted(sizes))
            } else {
                let mut prior = self.prior_context();
                for entry in conversation.iter().rev() {
                    if !prior.push(entry.clone()) {
                        break;
                    }
                }
                if prior.is_empty() && !conversation.is_empty() {
                    return Err(Error::context("newest history group exceeds context limit"));
                }
                (prior.into_entries(), Sizes::default())
            };
        check_prior_context_envelope(&prior_context)?;
        Ok((self.accepted(accepted, prior_context, expires_at_ms), sizes))
    }
    /// Starts the prior context of a run this agent is about to accept, for a store that reads
    /// a conversation's history itself; see [`PriorContext`].
    pub fn prior_context(&self) -> PriorContext<'_> {
        let definition = &*self.definition;
        PriorContext::new(
            definition
                .context_policy
                .as_ref()
                .map(|(policy, _)| &**policy),
            definition.limits.max_context_bytes,
        )
    }
    /// Accepts `input` with the prior context collected in `prior`, which must come from this
    /// agent's [`prior_context`](Self::prior_context). Otherwise as [`new_run`](Self::new_run),
    /// except that a newest entry `prior` refused is left out without an error.
    ///
    /// Fails with [`Error::Input`] if `input` nests JSON containers deeper than 64 levels, or if
    /// the retained `prior_context` envelope cannot be decoded within `serde_json`'s recursion
    /// limit.
    pub fn new_run_from(
        &self,
        conversation_id: impl Into<String>,
        input: Value,
        prior: PriorContext<'_>,
        expires_at_ms: Option<u64>,
    ) -> Result<RunState> {
        let accepted = self.check_acceptance(conversation_id.into(), input)?;
        let prior_context = prior.into_entries();
        check_prior_context_envelope(&prior_context)?;
        Ok(self.accepted(accepted, prior_context, expires_at_ms))
    }
    /// What every acceptance checks before it retains any context: the conversation ID, the
    /// input and the input's history entry.
    fn check_acceptance(
        &self,
        conversation_id: String,
        input: Value,
    ) -> Result<(String, Value, HistoryEntry)> {
        let definition = &*self.definition;
        check_json_depth(&input).map_err(Error::input)?;
        (definition.validate_input)(&input).map_err(Error::input)?;
        if conversation_id.is_empty() || conversation_id.len() > 1024 {
            return Err(Error::input("conversation ID must be 1..1024 bytes"));
        }
        let input_entry = HistoryEntry::Input(input.clone());
        if encoded_len(&input_entry) + 2 > definition.limits.max_context_bytes {
            return Err(Error::input("input exceeds context limit"));
        }
        Ok((conversation_id, input, input_entry))
    }
    fn accepted(
        &self,
        (conversation_id, input, input_entry): (String, Value, HistoryEntry),
        prior_context: Vec<HistoryEntry>,
        expires_at_ms: Option<u64>,
    ) -> RunState {
        let definition = &*self.definition;
        RunState {
            version: STATE_VERSION,
            id: RunId::new_v4(),
            conversation_id,
            agent_id: definition.id.clone(),
            binding: definition.binding.clone(),
            input,
            limits: definition.limits.clone(),
            expires_at_ms,
            generation: 0,
            revision: 0,
            cancel_requested: false,
            phase: Phase::Ready,
            usage: Usage::default(),
            prior_context,
            history: vec![input_entry],
            pending_response: None,
            operations: vec![],
            parent: None,
            children: vec![],
            child_usage: Usage::default(),
        }
    }
    /// The same agent with its types erased, to serve beside agents of other types or to
    /// accept JSON input. Shares the definition, so its binding is the same.
    pub fn erased(&self) -> Agent {
        Agent {
            definition: self.definition.clone(),
            types: PhantomData,
        }
    }
    /// Drives a run this agent accepted, or one stored with an equal binding, until it settles
    /// or waits. The same state machine serves memory and durable execution. No child work is
    /// detached.
    ///
    /// A failure of the run's own work settles it as [`Settlement::Failed`] and returns `Ok`;
    /// only errors for which [`Error::fails_run`] is false are returned, leaving the run as of
    /// its last checkpoint.
    pub async fn drive(
        &self,
        state: &mut RunState,
        checkpoint: &dyn Checkpoint,
        control: RunControl,
    ) -> Result<()> {
        let sizes = &mut Sizes::default();
        self.definition
            .drive(state, sizes, CommitTarget::Checkpoint(checkpoint), control)
            .await
    }
}
impl<I: Serialize + 'static, O: DeserializeOwned> Agent<I, O> {
    /// Convenience API for runs that finish without application input. Use `drive` for
    /// resumable waits.
    ///
    /// Returns the run's output once it completes. A run that ends any other way is an error
    /// naming how, and stays in `conversation.last_run`:
    /// - [`Error::Waiting`]: a tool waits for approval, input, reconciliation or a timer.
    ///   Resolve it through `last_run` and call [`resume`](Self::resume).
    /// - [`Error::Stopped`]: a limit stopped the run, with its [`StopReason`].
    /// - [`Error::Failed`]: the run failed, with its [`Settlement::Failed`] message.
    /// - [`Error::Cancelled`]: the run was cancelled.
    ///
    /// Other errors are the request's or the engine's own, as for [`drive`](Self::drive).
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use serde_json::json;
    /// # use agent_rs::*;
    /// # async fn example(agent: Agent<String, String>) -> Result<()> {
    /// let mut conversation = Conversation::default();
    /// match agent.run(&mut conversation, "hello").await {
    ///     Ok(reply) => println!("{reply}"),
    ///     Err(Error::Stopped(StopReason::Tokens)) => println!("out of tokens"),
    ///     Err(Error::Waiting) => {
    ///         let run = conversation.last_run.as_mut().expect("retained");
    ///         let call_id = run.operations[0].call.id.clone();
    ///         run.resolve(&call_id, Resolution::Approve(true))?;
    ///         let reply = agent.resume(&mut conversation, RunControl::default()).await?;
    ///         println!("{reply}");
    ///     }
    ///     Err(error) => return Err(error),
    /// }
    /// # Ok(()) }
    /// ```
    /// Runs an input on `conversation` and returns the final output.
    ///
    /// Dropping the returned future signals the in-flight attempt's cancellation token and
    /// publishes committed entries to `conversation.history`, but cannot await asynchronous
    /// cleanup. To stop a run with bounded cleanup, pass a [`RunControl`] to [`drive`](Self::drive)
    /// or [`resume`](Self::resume), signal `cancel` or `shutdown`, and await completion.
    pub async fn run(&self, conversation: &mut Conversation, input: impl Into<I>) -> Result<O> {
        conversation.check_owns_last_run()?;
        if conversation
            .last_run
            .as_ref()
            .is_some_and(|run| !run.is_terminal() || run.has_uncertainty())
        {
            return Err(Error::ConversationBusy);
        }
        let input = into_json(input.into())?;
        let (state, mut sizes) = self.measured_run(
            conversation.id().to_owned(),
            input,
            &conversation.history,
            None,
        )?;
        conversation.published = Some((state.id, 0));
        conversation.last_run = Some(state);
        self.resume_from(conversation, &mut sizes, RunControl::default())
            .await
    }
    /// Resume a retained in-memory run after resolving its wait through `last_run`. Ends as
    /// [`run`](Self::run) does.
    pub async fn resume(&self, conversation: &mut Conversation, control: RunControl) -> Result<O> {
        self.resume_from(conversation, &mut Sizes::default(), control)
            .await
    }
    async fn resume_from(
        &self,
        conversation: &mut Conversation,
        sizes: &mut Sizes,
        control: RunControl,
    ) -> Result<O> {
        conversation.check_owns_last_run()?;
        let state = conversation.last_run.take().ok_or(Error::NotFound)?;
        let published = match conversation.published {
            Some((id, len)) if id == state.id => len.min(state.history.len()),
            _ => state.history.len(),
        };
        struct Restore<'a> {
            conversation: &'a mut Conversation,
            state: Option<RunState>,
            published: usize,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                if let Some(state) = self.state.take() {
                    let from = self.published.min(state.history.len());
                    self.conversation
                        .history
                        .extend(state.history[from..].iter().cloned());
                    self.conversation.published = Some((state.id, state.history.len()));
                    self.conversation.last_run = Some(state);
                }
            }
        }
        let mut restore = Restore {
            conversation,
            state: Some(state),
            published,
        };
        let result = self
            .definition
            .drive(
                restore.state.as_mut().expect("state held for drive"),
                sizes,
                CommitTarget::Memory,
                control,
            )
            .await;
        let outcome = match result {
            Err(error) => Err(error),
            Ok(()) => match &restore.state.as_ref().expect("state held").phase {
                Phase::Settled(Settlement::Completed(value)) => {
                    O::deserialize(value).map_err(Error::model_output)
                }
                Phase::Settled(Settlement::Stopped(reason)) => Err(Error::Stopped(reason.clone())),
                Phase::Settled(Settlement::Failed(reason)) => {
                    Err(Error::Failed(ErrorDetail::message(reason.clone())))
                }
                Phase::Settled(Settlement::Cancelled) => Err(Error::Cancelled),
                Phase::Ready | Phase::ModelInFlight | Phase::Tools => Err(Error::Waiting),
            },
        };
        drop(restore);
        outcome
    }
}
impl Definition {
    /// The one place the durable binding is composed, once, by [`AgentBuilder::build`].
    /// Everything a stored run must agree with to resume contributes here and only here: a new
    /// part, such as a model adapter's identity or attached subagents, is one more optional key.
    /// A part that is absent adds no key, so adding one leaves the binding of every existing
    /// definition byte-identical.
    fn compose_binding(&self) -> Value {
        let mut binding = json!({"id":self.id,"instructions":&*self.instructions,"model":&*self.config,"tools":&*self.tool_specs,
            "input_schema":self.input_schema,"output_schema":&*self.output_schema,"limits":self.limits});
        if let Some((policy, max_bytes)) = &self.context_policy {
            binding["context_policy"] = json!({"binding":policy.binding(),"max_bytes":max_bytes});
        }
        if let Some(window) = &self.context_window {
            binding["context_window"] = json!(window);
        }
        let adapter = self.model.binding();
        if !adapter.is_null() {
            binding["model_adapter"] = adapter;
        }
        if let Some(subagents) = &self.subagents {
            binding["subagents"] = subagents.binding();
        }
        if let Some(skills) = &self.skills {
            binding["skills"] = skills.binding();
        }
        binding
    }
    /// What the model's call of `name` runs: the one place an operation is classified.
    fn work(&self, name: &str) -> Option<Work<'_>> {
        match self.tools.get(name) {
            Some(tool) => Some(Work::Tool(tool)),
            None => self.subagents.as_ref()?.get(name).map(Work::Delegate),
        }
    }
    /// What an operation recorded runs, provided this definition has it under the same contract.
    fn recorded(&self, op: &Operation) -> Result<Work<'_>> {
        self.work(&op.call.name)
            .filter(|work| work.spec() == &op.spec)
            .ok_or_else(|| Error::incompatible(format!("tool contract differs: {}", op.call.name)))
    }
}
/// Why a compaction summary call was triggered.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CompactionTrigger {
    /// The estimated prompt reached the context window's compaction threshold.
    Threshold,
    /// The provider rejected the turn as too large, so the compaction cuts deeper.
    ProviderOverflow,
}
impl CompactionTrigger {
    fn is_forced(self) -> bool {
        matches!(self, Self::ProviderOverflow)
    }
}
/// What one model call is for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// A turn of the conversation.
    Chat,
    /// The summary request of a compaction.
    Compact(CompactionTrigger),
}
/// What one operation runs: a tool, or a delegation to a child agent.
#[derive(Clone, Copy)]
enum Work<'a> {
    Tool(&'a Arc<dyn Tool>),
    Delegate(&'a Subagent),
}
impl Work<'_> {
    fn spec(&self) -> &ToolSpec {
        match self {
            Self::Tool(tool) => tool.spec(),
            Self::Delegate(subagent) => subagent.spec(),
        }
    }
    fn validate(&self, arguments: &Value) -> Result<()> {
        match self {
            Self::Tool(tool) => tool.validate(arguments),
            Self::Delegate(subagent) => subagent.validate(arguments),
        }
    }
}

/// Defines an [`Agent`], from [`Agent::builder`]. Options may be set in any order and nothing
/// is checked until [`build`](Self::build).
///
/// `I` and `O` are the agent's input and output types, `Value` until
/// [`input`](Self::input) or [`output`](Self::output) names them. They fix the schemas the
/// agent publishes and validates against.
#[must_use = "an agent builder does nothing until `build` is called"]
pub struct AgentBuilder<I = Value, O = Value> {
    id: String,
    instructions: String,
    model: Arc<dyn Model>,
    config: ModelConfig,
    tools: Vec<Arc<dyn Tool>>,
    limits: Limits,
    authorizer: Option<Arc<dyn Authorizer>>,
    context_policy: Option<(Arc<dyn ContextPolicy>, usize)>,
    context_window: Option<ContextWindow>,
    subagents: Option<(usize, Vec<Subagent>)>,
    skills: Option<Skills>,
    types: PhantomData<fn(I) -> O>,
}
impl<I, O> AgentBuilder<I, O> {
    /// System instructions for every model turn. Defaults to none.
    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = instructions.into();
        self
    }
    /// Provider configuration for every model turn. Defaults to [`ModelConfig::default`].
    pub fn config(mut self, config: ModelConfig) -> Self {
        self.config = config;
        self
    }
    /// Adds one tool. Tools are offered to the model in the order they are added.
    pub fn tool(mut self, tool: Arc<dyn Tool>) -> Self {
        self.tools.push(tool);
        self
    }
    /// Adds several tools, after any already added.
    pub fn tools(mut self, tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> Self {
        self.tools.extend(tools);
        self
    }
    /// Bounds for every run. Defaults to [`Limits::default`].
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
    /// Decides whether each tool call may run. Defaults to [`AllowAll`](crate::AllowAll).
    pub fn authorizer(mut self, authorizer: Arc<dyn Authorizer>) -> Self {
        self.authorizer = Some(authorizer);
        self
    }
    /// Opt into a [`ContextPolicy`]. `max_derived_bytes` caps the encoded array of its derived
    /// context within `max_context_bytes`; a policy that adds none may pass zero.
    pub fn context_policy(
        mut self,
        policy: Arc<dyn ContextPolicy>,
        max_derived_bytes: usize,
    ) -> Self {
        self.context_policy = Some((policy, max_derived_bytes));
        self
    }
    /// The model's context window. With one, the engine keeps every conversation inside it: it
    /// compacts the conversation into a summary before a turn that would not fit, and compacts
    /// and retries once when the provider rejects a turn as too large. It also refuses a tool
    /// result that one turn has no room for, with an error the model can act on. See
    /// [`ContextWindow`].
    /// Defaults to none, which leaves `max_context_bytes` as the only bound.
    pub fn context_window(mut self, window: ContextWindow) -> Self {
        self.context_window = Some(window);
        self
    }
    /// Child agents the model can delegate to, each called like a tool; see [`Subagent`]. At
    /// most `max_parallel` children run at once, 1..=1024, beside up to `max_parallel_tools`
    /// tools. Replaces any subagents set before.
    pub fn subagents(
        mut self,
        max_parallel: usize,
        subagents: impl IntoIterator<Item = Subagent>,
    ) -> Self {
        self.subagents = Some((max_parallel, subagents.into_iter().collect()));
        self
    }
    /// Attaches an Agent Skills catalog; see [`Skills`]. Preloaded skills are rendered into the
    /// agent's static instructions, on-demand skills are advertised in `<available_skills>` with
    /// an in-memory reader tool, and deterministic rules or slash commands activate skills per
    /// run. Replaces any skills set before.
    pub fn skills(mut self, skills: Skills) -> Self {
        self.skills = Some(skills);
        self
    }
    /// Names the input type. The agent publishes its JSON schema and rejects input that does not
    /// deserialize as `T`.
    pub fn input<T>(self) -> AgentBuilder<T, O> {
        self.retype()
    }
    /// Names the output type. The model is given its JSON schema, and a final output that does
    /// not deserialize as `T` fails the run.
    pub fn output<T>(self) -> AgentBuilder<I, T> {
        self.retype()
    }
    fn retype<I2, O2>(self) -> AgentBuilder<I2, O2> {
        AgentBuilder {
            id: self.id,
            instructions: self.instructions,
            model: self.model,
            config: self.config,
            tools: self.tools,
            limits: self.limits,
            authorizer: self.authorizer,
            context_policy: self.context_policy,
            context_window: self.context_window,
            subagents: self.subagents,
            skills: self.skills,
            types: PhantomData,
        }
    }
}
impl<I, O> AgentBuilder<I, O>
where
    I: DeserializeOwned + JsonSchema + 'static,
    O: DeserializeOwned + JsonSchema + 'static,
{
    /// Checks the definition and composes its binding. Fails with [`Error::Config`] for an ID
    /// outside 1..=256 bytes, a zero parallelism, byte limit or timeout, a duplicate, unbounded
    /// or unversioned tool name, an idempotent tool without a retry contract, a derived
    /// context cap above `max_context_bytes`, a [`ContextWindow`] whose thresholds do not fit
    /// it, or subagents whose parallelism is outside
    /// 1..=1024, whose names are unbounded or shared with a tool or another subagent, or whose
    /// agents have subagents of their own.
    pub fn build(self) -> Result<Agent<I, O>> {
        let Self {
            id,
            mut instructions,
            model,
            config,
            mut tools,
            limits,
            authorizer,
            context_policy,
            context_window,
            subagents,
            skills,
            types: _,
        } = self;
        if id.is_empty() || id.len() > 256 {
            return Err(Error::config("agent ID must be 1..256 bytes"));
        }
        if config.temperature.is_some_and(|t| !t.is_finite()) {
            return Err(Error::config("model temperature must be finite"));
        }
        if limits.max_parallel_tools == 0
            || limits.max_response_bytes == 0
            || limits.max_tool_output_bytes == 0
            || limits.max_context_bytes < 2
            || limits.operation_timeout_ms == 0
            || limits.cleanup_timeout_ms == 0
        {
            return Err(Error::config(
                "parallelism, byte limits, and timeouts must be positive",
            ));
        }
        let input_schema = serde_json::to_value(schema_for!(I)).expect("schema serialization");
        let output_schema =
            Arc::new(serde_json::to_value(schema_for!(O)).expect("schema serialization"));
        if let Some(skills) = &skills {
            instructions = skills.validate_and_render_static(&instructions)?;
            if let Some(reader) = skills.reader_tool() {
                if model.binding().get("provider").and_then(Value::as_str) == Some("llama.cpp")
                    && !crate::model::accepts_plain_text(&output_schema)
                {
                    return Err(Error::config(
                        "llama-server cannot combine structured JSON output grammars with the skill reader tool; use `.without_reader_tool()` with preloaded/manual skills or use a string/Value output type",
                    ));
                }
                tools.push(reader);
            }
        }
        let mut by_name = HashMap::with_capacity(tools.len());
        for tool in &tools {
            let spec = tool.spec();
            if spec.name.is_empty()
                || spec.name.len() > 256
                || by_name.insert(spec.name.clone(), tool.clone()).is_some()
                || spec.version.is_empty()
            {
                return Err(Error::config(
                    "tool names must be unique, bounded, and versioned",
                ));
            }
            if matches!(&spec.retry, RetryPolicy::Idempotent { contract } if contract.is_empty()) {
                return Err(Error::config("idempotent tools require a retry contract"));
            }
        }
        if context_policy
            .as_ref()
            .is_some_and(|(_, max_derived_bytes)| *max_derived_bytes > limits.max_context_bytes)
        {
            return Err(Error::config(
                "derived context cap must fit the context limit",
            ));
        }
        if let Some(window) = &context_window {
            window.validate()?;
        }
        let subagents = subagents
            .map(|(max_parallel, subagents)| Subagents::new(max_parallel, subagents, &by_name))
            .transpose()?
            .flatten();
        let mut definition = Definition {
            id,
            instructions: instructions.into(),
            model,
            config: Arc::new(config),
            tool_specs: match &subagents {
                None => tools.iter().map(|tool| tool.spec().clone()).collect(),
                Some(subagents) => (tools.iter().map(|tool| tool.spec().clone()))
                    .chain(subagents.specs())
                    .collect(),
            },
            tools: by_name,
            subagents,
            limits,
            input_schema,
            output_schema,
            validate_input: validate::<I>,
            validate_output: validate::<O>,
            authorizer,
            context_policy,
            context_window,
            skills,
            binding: Arc::default(),
        };
        if let Some(window) = &definition.context_window
            && compaction::Density::DEFAULT.tokens(definition.overhead_bytes())
                >= window.compact_at()
        {
            return Err(Error::config(
                "static agent overhead leaves no room in the context window",
            ));
        }
        let binding = definition.compose_binding();
        check_json_depth(&binding).map_err(Error::config)?;
        definition.binding = Arc::new(binding);
        Ok(Agent {
            definition: Arc::new(definition),
            types: PhantomData,
        })
    }
}

/// A commit must atomically retain evidence, operations, and the new checkpoint.
/// On success it advances `revision`; on failure callers must reload authoritative state.
///
/// A commit that is fenced fails with [`Error::Stale`], one whose stored state cannot hold this
/// run with [`Error::Incompatible`], and any other failure with [`Error::Storage`]. The engine
/// reports any other kind of error as `Storage`, with the original as its cause, so a failed
/// commit never fails the run: see [`Error::fails_run`].
/// The durable outcome of [`Checkpoint::commit`]: the new persisted revision and any atomic
/// steering effect applied during the same commit.
#[derive(Clone, Debug, PartialEq)]
#[must_use]
#[non_exhaustive]
pub struct CommitOutcome {
    /// The persisted revision after the commit; must be strictly greater than `state.revision`.
    pub revision: u64,
    /// Steering effect applied atomically during the commit.
    pub effect: CommitEffect,
}
impl CommitOutcome {
    /// A commit that persisted `state` unchanged at `revision`.
    pub const fn unchanged(revision: u64) -> Self {
        Self {
            revision,
            effect: CommitEffect::Unchanged,
        }
    }
    /// A model-dispatch commit that atomically appended queued steering entries.
    pub const fn steered(revision: u64, entries: Vec<HistoryEntry>) -> Self {
        Self {
            revision,
            effect: CommitEffect::Steered(entries),
        }
    }
    /// A completion commit that found queued steering and persisted [`Phase::Ready`] instead.
    pub const fn reopened(revision: u64) -> Self {
        Self {
            revision,
            effect: CommitEffect::Reopened,
        }
    }
}

/// Steering effect returned by [`Checkpoint::commit`] and applied to [`RunState`] by the engine.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum CommitEffect {
    /// Only `state.revision` advanced.
    Unchanged,
    /// Queued instructions were appended as [`HistoryEntry::Steering`] during a model-dispatch
    /// commit.
    Steered(Vec<HistoryEntry>),
    /// A [`Settlement::Completed`] commit found queued steering and persisted [`Phase::Ready`]
    /// instead.
    Reopened,
}

/// Persists a run's progress before and after each external effect.
///
/// # What a commit may report
///
/// [`commit`](Self::commit) receives an immutable snapshot (`&RunState`) so a checkpoint cannot
/// mutate any field of the caller's state directly. Instead, it returns a [`CommitOutcome`] carrying
/// the new revision (which must advance past `state.revision`) and an optional [`CommitEffect`].
/// Only a [`SteeringStore`](crate::SteeringStore) reports a non-`Unchanged` effect, only while the
/// run has queued instructions, and each is part of the same atomic, fenced write:
///
/// - **Dispatch (`CommitEffect::Steered`).** A commit of a state in [`Phase::ModelInFlight`],
///   which is the commit of a model call's intent, appends every queued instruction as a
///   [`HistoryEntry::Steering`], in acceptance order, and persists them as applied. The engine
///   assembles the turn's context after this commit, so the model request includes them.
/// - **Completion (`CommitEffect::Reopened`).** A commit of [`Settlement::Completed`] persists
///   [`Phase::Ready`] instead and reports [`CommitEffect::Reopened`]: the completed exchange stays
///   in history, and the run goes on to another model turn, which applies the instructions. Other
///   settlements are final, and instructions still queued then are never applied.
///
/// Steering targets a root run, never a child of an [attached subagent](crate::Subagent). A
/// child's progress, admission and settlement reach its root's checkpoint as commits of the root,
/// in [`Phase::Tools`]: the engine applies each to the root's copy of the child before the root
/// commits, so they are the caller's changes, not the commit's. None of these commits is a
/// dispatch, so queued instructions wait for the root's own next model turn; a root completes only
/// once every child has settled, so a reopened completion never leaves a child unsettled; and no
/// child's history ever receives an instruction.
///
/// The engine checks every [`CommitOutcome`] against this contract and reports an invalid
/// revision or effect as [`Error::Storage`].
#[async_trait]
pub trait Checkpoint: Send + Sync {
    /// Persists `state` as the run's new checkpoint and returns the committed revision and any
    /// atomic steering effect.
    async fn commit(&self, state: &RunState) -> Result<CommitOutcome>;
}
/// A checkpoint that persists nothing and only advances the revision, for runs that live in
/// memory, as [`Agent::run`] does.
#[derive(Default)]
pub struct MemoryCheckpoint;
#[async_trait]
impl Checkpoint for MemoryCheckpoint {
    async fn commit(&self, state: &RunState) -> Result<CommitOutcome> {
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::storage("revision counter overflowed"))?;
        Ok(CommitOutcome::unchanged(revision))
    }
}
/// How the caller of [`Agent::drive`] can stop a run and observe it. The default never stops
/// and sends no events:
///
/// ```
/// # use tokio_util::sync::CancellationToken;
/// # use agent_rs::RunControl;
/// let cancel = CancellationToken::new();
/// let control = RunControl::default().with_cancel(cancel.clone());
/// ```
#[derive(Clone, Default)]
#[must_use]
#[non_exhaustive]
pub struct RunControl {
    /// Cancelling it settles the run as [`Settlement::Cancelled`], interrupting the work in
    /// flight; an operation dispatched without a recorded outcome is left
    /// [`Unknown`](OperationStatus::Unknown).
    pub cancel: CancellationToken,
    /// Cancelling it stops driving the run without settling it: `drive` returns
    /// [`Error::Interrupted`] and the run resumes from its last checkpoint.
    pub shutdown: CancellationToken,
    /// Best-effort transient events, each naming its run, so one channel may serve many runs.
    /// A full channel drops events and never blocks execution.
    pub events: Option<mpsc::Sender<ProgressEvent>>,
}
impl RunControl {
    /// Sets [`cancel`](Self::cancel).
    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
    /// Sets [`shutdown`](Self::shutdown).
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }
    /// Sends progress events to `events`; see [`events`](Self::events).
    pub fn with_events(mut self, events: mpsc::Sender<ProgressEvent>) -> Self {
        self.events = Some(events);
        self
    }
}
/// An in-memory conversation for [`Agent::run`] and [`Agent::resume`]: its ID, its history and
/// its latest run. Start an empty one with [`Conversation::default`].
///
/// Every run of the conversation records its [`id`](Self::id) as `RunState::conversation_id`,
/// and a [`ContextPolicy`] receives it to scope per-conversation state. A default conversation
/// has a fresh, unique ID; name one with [`Conversation::new`] when that state outlives the
/// process.
#[derive(Default, Debug)]
#[non_exhaustive]
pub struct Conversation {
    /// Every entry of every run, in order. A run starts from the suffix that fits its context
    /// limit; `run` and `resume` append the run's new entries when they return.
    pub history: Vec<HistoryEntry>,
    /// The latest run, retained even when `run` or `resume` returns an error, so its waits and
    /// uncertain outcomes stay visible and resolvable with [`RunState::resolve`]. `run` and
    /// `resume` fail with [`Error::Input`] if it belongs to another conversation ID.
    pub last_run: Option<RunState>,
    id: ConversationId,
    /// Last run ID and number of its history entries already appended to `history`.
    published: Option<(RunId, usize)>,
}
impl Conversation {
    /// An empty conversation named `id`, which must be 1..=1024 bytes for a run to start.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            history: Vec::new(),
            last_run: None,
            id: ConversationId::Named(id.into()),
            published: None,
        }
    }
    /// A conversation with a fresh, unique ID that continues from `history`, with no run in
    /// progress.
    pub fn with_history(history: Vec<HistoryEntry>) -> Self {
        Self {
            history,
            last_run: None,
            id: ConversationId::default(),
            published: None,
        }
    }
    /// The conversation ID every run of it records. It never changes.
    pub fn id(&self) -> &str {
        self.id.as_str()
    }
    /// Refuses a retained run accepted under another ID, so per-conversation state stays scoped.
    fn check_owns_last_run(&self) -> Result<()> {
        match &self.last_run {
            Some(run) if run.conversation_id != self.id() => Err(Error::input(
                "the retained run belongs to another conversation ID",
            )),
            _ => Ok(()),
        }
    }
}
/// A conversation's ID. A generated one is kept inline, so a default conversation allocates
/// nothing until a run copies its ID.
enum ConversationId {
    Named(String),
    /// A hyphenated, lowercase v4 UUID.
    Generated([u8; 36]),
}
impl Default for ConversationId {
    fn default() -> Self {
        let mut id = [0; 36];
        RunId::new_v4().as_uuid().hyphenated().encode_lower(&mut id);
        Self::Generated(id)
    }
}
impl ConversationId {
    fn as_str(&self) -> &str {
        match self {
            Self::Named(id) => id,
            Self::Generated(id) => std::str::from_utf8(id).expect("a hyphenated UUID is ASCII"),
        }
    }
}
impl std::fmt::Debug for ConversationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_str().fmt(f)
    }
}
#[derive(Clone, Copy)]
pub(super) enum CommitTarget<'a> {
    Memory,
    Checkpoint(&'a dyn Checkpoint),
}

/// The state machine runs on the shared definition of the agent being driven.
impl Definition {
    pub(super) async fn drive(
        &self,
        state: &mut RunState,
        sizes: &mut Sizes,
        checkpoint: CommitTarget<'_>,
        control: RunControl,
    ) -> Result<()> {
        let span = tracing::info_span!("invoke_agent",
            otel.name = %format_args!("invoke_agent {}", self.id), otel.kind = "internal",
            gen_ai.operation.name = "invoke_agent", gen_ai.agent.id = %self.id, run_id = %state.id,
            parent_run_id = state.parent.as_ref().map(|p| tracing::field::display(p.run_id)),
            gen_ai.conversation.id = state.parent.is_none().then_some(state.conversation_id.as_str()),
            outcome = Empty, error.type = Empty
        );
        let result = async {
            // A run accepted by this definition shares its binding; a stored one compares by value.
            if state.version != STATE_VERSION
                || state.agent_id != self.id
                || !(Arc::ptr_eq(&state.binding, &self.binding) || state.binding == self.binding)
                || state.limits != self.limits
            {
                return Err(Error::incompatible(
                    "persisted state or immutable agent definition differs",
                ));
            }
            if state.is_terminal() {
                return Ok(());
            }
            let mut recovered = self.recover(state)?;
            if !state.children.is_empty() {
                recovered |= subagent::recover_children(self, state)?;
            }
            if recovered {
                commit(checkpoint, state, &control).await?;
            }
            // Whether the turn being attempted has already been compacted for a provider's
            // rejection, so a second rejection fails the run.
            let mut overflowed = false;
            loop {
                if state.cancel_requested || control.cancel.is_cancelled() {
                    state.cancel_requested = true;
                    uncertain_dispatched(state, "cancelled after dispatch");
                    return settle(self, checkpoint, state, &control, Settlement::Cancelled).await;
                }
                if control.shutdown.is_cancelled() {
                    return Err(Error::Interrupted);
                }
                if state.expires_at_ms.is_some_and(|t| t <= now_ms()) {
                    return settle(
                        self,
                        checkpoint,
                        state,
                        &control,
                        Settlement::Stopped(StopReason::Expired),
                    )
                    .await;
                }
                let batch = matches!(state.phase, Phase::Tools);
                let step = match state.phase {
                    Phase::Ready => {
                        if let Some(reason) = exhausted(state, true, 0) {
                            return settle(
                                self,
                                checkpoint,
                                state,
                                &control,
                                Settlement::Stopped(reason),
                            )
                            .await;
                        }
                        if self.compaction_due(state, sizes) {
                            self.model_turn(
                                state,
                                sizes,
                                checkpoint,
                                &control,
                                Turn::Compact(CompactionTrigger::Threshold),
                            )
                            .await
                        } else {
                            match self
                                .model_turn(state, sizes, checkpoint, &control, Turn::Chat)
                                .await
                            {
                                // The provider says the turn does not fit: compact harder than
                                // the estimate asked for, once, and make the turn again.
                                Err(Error::ContextOverflow(_))
                                    if !overflowed && self.can_compact(state, sizes, true) =>
                                {
                                    overflowed = true;
                                    self.model_turn(
                                        state,
                                        sizes,
                                        checkpoint,
                                        &control,
                                        Turn::Compact(CompactionTrigger::ProviderOverflow),
                                    )
                                    .await
                                }
                                step => {
                                    overflowed &= step.is_err();
                                    step
                                }
                            }
                        }
                    }
                    Phase::Tools => self.tool_batch(state, sizes, checkpoint, &control).await,
                    Phase::Settled(_) => return Ok(()),
                    Phase::ModelInFlight => {
                        return Err(Error::input("unexpected in-flight model state"));
                    }
                };
                match step {
                    Ok(()) => {}
                    // Cancellation interrupted the work; the next iteration settles the run.
                    Err(Error::Interrupted) if control.cancel.is_cancelled() => continue,
                    Err(error) if error.fails_run() => {
                        let reason = bounded_error(&error, state.limits.max_tool_output_bytes);
                        return settle(
                            self,
                            checkpoint,
                            state,
                            &control,
                            Settlement::Failed(reason),
                        )
                        .await;
                    }
                    Err(error) => return Err(error),
                }
                // A batch still in `Tools` waits on approval, input, reconciliation or a timer.
                if batch && matches!(state.phase, Phase::Tools) {
                    return Ok(());
                }
            }
        }
        .instrument(span.clone())
        .await;
        telemetry::record_drive(&span, state, &result);
        result
    }

    /// Recovers work an earlier execution left in flight: a model call is made again, and a
    /// dispatched call that must not repeat becomes `Unknown`. Returns whether anything changed.
    fn recover(&self, state: &mut RunState) -> Result<bool> {
        let mut recovered = false;
        if matches!(state.phase, Phase::ModelInFlight) {
            telemetry::Call::model(state).recovered(None);
            state.phase = Phase::Ready;
            recovered = true;
        }
        let call = telemetry::Call::model(state);
        for (index, op) in state.operations.iter_mut().enumerate() {
            if matches!(op.status, OperationStatus::Dispatched) {
                self.recorded(op)?;
                if op.spec.retry == RetryPolicy::Never {
                    op.status = OperationStatus::Unknown {
                        reason: "execution ended after dispatch without a recorded outcome".into(),
                    };
                    let call = telemetry::Call {
                        index: Some(index),
                        ..call
                    };
                    call.recovered(Some(&op.spec.name));
                    telemetry::unknown(&Span::none(), op, call);
                    recovered = true;
                }
                // Keep retryable uncertain work Dispatched until it really retries. This
                // preserves the uncertainty if cancellation arrives during authorization.
            }
        }
        Ok(recovered)
    }
    /// Bytes of every request that are not context: instructions, tool specs, the output schema
    /// and the most derived context a policy may add.
    fn overhead_bytes(&self) -> usize {
        self.instructions.len()
            + encoded_len(&*self.tool_specs)
            + encoded_len(&*self.output_schema)
            + self.context_policy.as_ref().map_or(0, |(_, max)| *max)
    }
    /// Pure per-run active skill evaluation from `state`.
    fn turn_skills(&self, state: &RunState) -> TurnSkills {
        match &self.skills {
            Some(skills) => skills.evaluate_run(state),
            None => TurnSkills::default(),
        }
    }
    /// Overhead bytes including any per-turn `<active_skills>` section.
    fn overhead_bytes_for(&self, turn_skills: &TurnSkills) -> usize {
        self.overhead_bytes() + turn_skills.added_bytes(&self.instructions)
    }
    /// The estimated prompt of the run's next model turn.
    fn estimate_with(
        &self,
        state: &RunState,
        sizes: &mut Sizes,
        turn_skills: &TurnSkills,
    ) -> compaction::Estimate {
        let pinned = |entry: &HistoryEntry| self.pinned(entry);
        compaction::estimate(
            &state.prior_context,
            &state.history,
            sizes.of(state),
            self.overhead_bytes_for(turn_skills),
            turn_skills.min_anchor_index,
            &pinned,
        )
    }
    fn pinned(&self, entry: &HistoryEntry) -> bool {
        (self.context_policy.as_ref()).is_some_and(|(policy, _)| policy.pinned(entry))
    }
    /// Where a compaction of the run's context would cut, if it would cover anything.
    fn cut_with(
        &self,
        state: &RunState,
        sizes: &mut Sizes,
        forced: bool,
        turn_skills: &TurnSkills,
    ) -> Option<usize> {
        let window = self.context_window.as_ref()?;
        let pinned = |entry: &HistoryEntry| self.pinned(entry);
        let keep_bytes = window.keep_bytes(
            self.estimate_with(state, sizes, turn_skills).density,
            forced,
        );
        compaction::cut(
            &state.prior_context,
            &state.history,
            sizes.of(state),
            keep_bytes,
            forced,
            &pinned,
        )
    }
    /// Whether a compaction could be made now: there is a window, something to cover, and a
    /// model call left for the turn after it.
    fn can_compact(&self, state: &RunState, sizes: &mut Sizes, forced: bool) -> bool {
        let turn_skills = self.turn_skills(state);
        self.can_compact_with(state, sizes, forced, &turn_skills)
    }
    fn can_compact_with(
        &self,
        state: &RunState,
        sizes: &mut Sizes,
        forced: bool,
        turn_skills: &TurnSkills,
    ) -> bool {
        state
            .limits
            .max_model_calls
            .saturating_sub(state.usage.model_calls)
            >= 2
            && exhausted(state, true, 0).is_none()
            && self.cut_with(state, sizes, forced, turn_skills).is_some()
    }
    /// Whether an in-flight `Turn::Chat` (after `model_calls += 1` and `CommitEffect::Steered`)
    /// can switch cleanly to `Turn::Compact` under the same `ModelInFlight` checkpoint.
    fn can_switch_to_compact(
        &self,
        state: &RunState,
        sizes: &mut Sizes,
        turn_skills: &TurnSkills,
    ) -> bool {
        state.usage.model_calls < state.limits.max_model_calls
            && u128::from(state.usage.input_tokens) + u128::from(state.usage.output_tokens)
                < u128::from(state.limits.max_tokens)
            && self.cut_with(state, sizes, false, turn_skills).is_some()
    }
    /// Bytes of results the batch's exchange may record, with a context window: what the window
    /// has room for beside the instructions, active skills, tools, the batch's own calls and the
    /// entries the run always sends.
    fn result_budget(&self, state: &RunState, sizes: &mut Sizes) -> Option<usize> {
        let window = self.context_window.as_ref()?;
        let turn_skills = self.turn_skills(state);
        let pinned = |entry: &HistoryEntry| self.pinned(entry);
        // The exchange being recorded becomes the latest, so the one before it is not pinned.
        let always: usize = (sizes.of(state).1.iter().enumerate())
            .filter(|&(index, _)| pins(&state.history, index, None, &pinned))
            .map(|(_, size)| size + 1)
            .sum();
        let calls = state.pending_response.as_ref().map_or(0, encoded_len);
        let fixed = self.overhead_bytes_for(&turn_skills) + always + calls;
        Some(window.exchange_bytes(
            self.estimate_with(state, sizes, &turn_skills).density,
            fixed,
        ))
    }
    /// Whether the next turn's prompt is estimated to leave less than the window's reserve, and
    /// a compaction can be made first.
    fn compaction_due(&self, state: &RunState, sizes: &mut Sizes) -> bool {
        let Some(window) = self.context_window.as_ref() else {
            return false;
        };
        let turn_skills = self.turn_skills(state);
        self.estimate_with(state, sizes, &turn_skills)
            .conservative()
            >= window.compact_at()
            && self.can_compact_with(state, sizes, false, &turn_skills)
    }
    /// Immutable per-batch skill runtime context for `read_skill`, reconstructed purely from
    /// `state` so recovery into `Phase::Tools` sees the exact same active and uncompacted-loaded
    /// sets.
    fn skill_runtime(
        &self,
        state: &RunState,
        sizes: &mut Sizes,
    ) -> Option<Arc<SkillRuntimeContext>> {
        let skills = self.skills.as_ref()?;
        if !skills.registers_reader_tool() {
            return None;
        }
        let turn_skills = skills.evaluate_run(state);
        let tool_name = skills.tool_name();
        let selected_entries: Vec<&HistoryEntry> = select_history(
            &state.prior_context,
            &state.history,
            sizes.of(state),
            state.limits.max_context_bytes,
            &mut Vec::new(),
            0,
            |entry| self.pinned(entry),
        )
        .map(|(selected, _)| selected)
        .unwrap_or_else(|_| {
            let floor = compacted(&state.prior_context, &state.history)
                .map_or(0, |compacted| compacted.floor);
            state
                .prior_context
                .iter()
                .chain(&state.history)
                .skip(floor)
                .collect()
        });
        let mut loaded_skills = BTreeSet::new();
        for entry in selected_entries {
            if let HistoryEntry::Exchange { response, results } = entry {
                for (index, result) in results.iter().enumerate() {
                    if result.is_error {
                        continue;
                    }
                    let matched = |call: &&ToolCall| call.id == result.call_id;
                    let call = response
                        .tools
                        .get(index)
                        .filter(matched)
                        .or_else(|| response.tools.iter().find(matched));
                    if call.is_some_and(|call| call.name == tool_name)
                        && result.value.get("path").and_then(Value::as_str) == Some("SKILL.md")
                        && result
                            .value
                            .get("instructions")
                            .and_then(Value::as_str)
                            .is_some()
                        && let Some(skill) = result.value.get("skill").and_then(Value::as_str)
                    {
                        loaded_skills.insert(skill.to_owned());
                    }
                }
            }
        }
        Some(Arc::new(SkillRuntimeContext {
            active_skills: turn_skills.active_names,
            loaded_skills,
        }))
    }

    /// One model call: a turn of the conversation, or the summary request of a compaction.
    async fn model_turn(
        &self,
        state: &mut RunState,
        sizes: &mut Sizes,
        checkpoint: CommitTarget<'_>,
        control: &RunControl,
        mut turn: Turn,
    ) -> Result<()> {
        let model_turn = state
            .usage
            .model_calls
            .saturating_sub(state.child_usage.model_calls)
            + 1;
        let span = match turn {
            Turn::Chat => tracing::info_span!("chat",
                otel.name = %format_args!("chat {}", self.config.model), otel.kind = "client",
                gen_ai.operation.name = "chat", gen_ai.request.model = %self.config.model,
                turn = model_turn,
                gen_ai.usage.input_tokens = Empty, gen_ai.usage.output_tokens = Empty,
                response_bytes = Empty, time_to_first_delta_ms = Empty, outcome = Empty, error.type = Empty
            ),
            Turn::Compact(trigger) => tracing::info_span!("compact",
                otel.name = %format_args!("compact {}", self.config.model), otel.kind = "client",
                gen_ai.operation.name = "chat", gen_ai.request.model = %self.config.model,
                turn = model_turn, forced = trigger.is_forced(), summarized = Empty,
                gen_ai.usage.input_tokens = Empty, gen_ai.usage.output_tokens = Empty,
                response_bytes = Empty, time_to_first_delta_ms = Empty, outcome = Empty, error.type = Empty
            ),
        };
        // Reported usage survives rejection, interruption, timeout, and cleanup failure.
        let mut usage = crate::TokenUsage::default();
        let mut bytes = 0_usize;
        let mut response_bytes = 0_usize;
        let mut first_delta = None;
        let mut outcome_name = "rejected";
        let result = async {
            let (reservation, work_ms) = reserve(state);
            state.usage.model_calls += 1;
            state.phase = Phase::ModelInFlight;
            emit(
                state,
                control,
                match turn {
                    Turn::Chat => ProgressKind::ModelStarted,
                    Turn::Compact(_) => ProgressKind::CompactionStarted,
                },
            );
            commit(checkpoint, state, control).await?;
            // Recompute active skills and estimates after the dispatch commit so newly applied
            // `CommitEffect::Steered` entries can activate skills and trigger compaction cleanly
            // under the same `ModelInFlight` checkpoint.
            let turn_skills = self.turn_skills(state);
            let turn_overhead = self.overhead_bytes_for(&turn_skills);
            if turn == Turn::Chat
                && let Some(window) = &self.context_window
                && self.estimate_with(state, sizes, &turn_skills).conservative()
                    >= window.compact_at()
                && self.can_switch_to_compact(state, sizes, &turn_skills)
            {
                turn = Turn::Compact(CompactionTrigger::Threshold);
                emit(state, control, ProgressKind::CompactionStarted);
            }
            let started = Instant::now();
            let operation_cancel = CancellationToken::new();
            let _cancel_guard = operation_cancel.clone().drop_guard();
            let outcome = {
                let future = async {
                    let window = self
                        .context_window
                        .as_ref()
                        .map(|window| (window, self.estimate_with(state, sizes, &turn_skills)));
                    // Assemble context after the dispatch checkpoint and inside the operation's
                    // deadline, so the checkpoint can contribute history and preparation is bounded.
                    let (mut history, derived_context, derived_bytes) = assemble(
                        state,
                        sizes,
                        self.context_policy.as_ref(),
                        &operation_cancel,
                    )
                    .await?;
                    let unused_derived = self
                        .context_policy
                        .as_ref()
                        .map_or(0, |(_, max)| max.saturating_sub(derived_bytes));
                    if let Some((window, _)) = window {
                        let effective_overhead = turn_overhead.saturating_sub(unused_derived);
                        if compaction::Density::DEFAULT.tokens(effective_overhead)
                            >= window.compact_at()
                        {
                            return Err(Error::context(
                                "active skills and agent overhead leave no room in the context window",
                            ));
                        }
                    }
                    // A summary request sends what the compaction will cover and its instruction,
                    // not the recent entries it keeps: those are sent as recorded afterwards.
                    // What it sends is the start of the turn's own context, so a provider's
                    // prefix cache serves it.
                    let summary = match (turn, window) {
                        (Turn::Compact(trigger), Some((window, estimate))) => {
                            let forced = trigger.is_forced();
                            let floor = (self.cut_with(state, sizes, forced, &turn_skills))
                                .ok_or_else(|| Error::context("nothing is left to compact"))?;
                            let kept = (state.prior_context.iter().chain(&state.history))
                                .skip(floor)
                                .filter(|entry| !matches!(entry, HistoryEntry::Compaction { .. }))
                                .count();
                            history.truncate(history.len().saturating_sub(kept));
                            let instruction = window.instruction();
                            let overhead = turn_overhead.saturating_sub(unused_derived)
                                + instruction.len();
                            let max_bytes =
                                window.summary_context_bytes(estimate.density, overhead, forced);
                            // Its oldest entries are left out if even that does not fit, after
                            // the earlier summary it must carry forward.
                            let first = trim_summary_history(&mut history, max_bytes);
                            if history.len() <= first {
                                return Err(Error::context("nothing to summarize"));
                            }
                            Some(instruction)
                        }
                        (Turn::Compact(_), None) => {
                            return Err(Error::context("compaction needs a context window"));
                        }
                        (Turn::Chat, _) => None,
                    };
                    let mut remaining_tokens = state.limits.max_tokens.saturating_sub(
                        state
                            .usage
                            .input_tokens
                            .saturating_add(state.usage.output_tokens),
                    );
                    let mut output_schema = self.output_schema.clone();
                    let summary_entry = summary.map(|instruction| {
                        // Sent as a steering instruction is: the user's words, as written.
                        HistoryEntry::Steering {
                            id: crate::SteeringId::nil(),
                            instruction,
                        }
                    });
                    if let Some(entry) = &summary_entry {
                        history.push(entry);
                        // A summary is text. An agent that already answers in text keeps its own
                        // schema, so the request differs from a turn's only at its end.
                        if !crate::model::takes_any_text(&output_schema) {
                            output_schema = Arc::new(json!({"type": "string"}));
                        }
                    }
                    if let Some((window, estimate)) = window {
                        let request_estimate = estimate.without_unused_derived(unused_derived);
                        // A summary request's context may have been cut, so it is measured as
                        // sent, and it never needs more than the longest summary that is used.
                        let room = match turn {
                            Turn::Chat => window.output_room(request_estimate),
                            Turn::Compact(_) => {
                                let request_overhead =
                                    turn_overhead.saturating_sub(unused_derived);
                                let tokens = (request_estimate.density)
                                    .tokens(request_overhead + encoded_len(&history));
                                let instruction_tokens = history.last().map_or(0, |entry| {
                                    request_estimate.density.tokens(encoded_len(*entry))
                                });
                                let uncertain = request_estimate
                                    .uncertain
                                    .saturating_add(instruction_tokens)
                                    .min(tokens);
                                (window.output_room(compaction::Estimate::new(
                                    tokens,
                                    uncertain,
                                    request_estimate.density,
                                )))
                                .min(window.summary_tokens.saturating_mul(2))
                            }
                        };
                        remaining_tokens = remaining_tokens.min(room);
                    }
                    let composed_instructions =
                        turn_skills.compose_instructions(&self.instructions);
                    let instructions = composed_instructions
                        .as_ref()
                        .unwrap_or(&self.instructions);
                    let request = ModelRequestRef {
                        run_id: state.id,
                        instructions,
                        config: &self.config,
                        history: &history,
                        derived_context: &derived_context,
                        tools: &self.tool_specs,
                        output_schema: &output_schema,
                        // Children's model calls are in the run's usage but are not its turns.
                        turn: (state.usage.model_calls)
                            .saturating_sub(state.child_usage.model_calls),
                        max_response_bytes: state.limits.max_response_bytes,
                        remaining_tokens,
                        allow_tool_calls: turn == Turn::Chat,
                    };
                    let mut stream = self
                        .model
                        .stream_borrowed(request, operation_cancel.clone())
                        .await
                        .map_err(provider_error)?;
                    let mut response = None;
                    let mut events = 0_usize;
                    while let Some(event) = stream.next().await {
                        events += 1;
                        if events > state.limits.max_response_bytes.clamp(1, 65_536) {
                            return Err(Error::provider("model event count exceeds limit"));
                        }
                        if response.is_some() {
                            return Err(Error::provider(
                                "model emitted data after its complete response",
                            ));
                        }
                        match event.map_err(provider_error)? {
                            ModelEvent::Usage(reported) => record_usage(&mut usage, &reported)?,
                            ModelEvent::TextDelta(text) => {
                                first_delta.get_or_insert_with(|| started.elapsed());
                                bytes = bytes.saturating_add(text.len());
                                if bytes > state.limits.max_response_bytes {
                                    return Err(Error::provider(
                                        "stream exceeds response byte limit",
                                    ));
                                }
                                if turn == Turn::Chat {
                                    emit(state, control, ProgressKind::TextDelta(text));
                                }
                            }
                            ModelEvent::ReasoningDelta(text) => {
                                first_delta.get_or_insert_with(|| started.elapsed());
                                bytes = bytes.saturating_add(text.len());
                                if bytes > state.limits.max_response_bytes {
                                    return Err(Error::provider(
                                        "stream exceeds response byte limit",
                                    ));
                                }
                                if turn == Turn::Chat {
                                    emit(state, control, ProgressKind::ReasoningDelta(text));
                                }
                            }
                            ModelEvent::Response(value) => {
                                record_usage(&mut usage, &value.usage)?;
                                response_bytes = encoded_len(&value);
                                if response_bytes > state.limits.max_response_bytes {
                                    return Err(Error::provider("response exceeds byte limit"));
                                }
                                response = Some(value);
                            }
                        }
                    }
                    response
                        .ok_or_else(|| Error::provider("stream ended without a complete response"))
                };
                run_work(future, work_deadline(state, started, work_ms), control).await
            };
            match &outcome {
                WorkOutcome::TimedOut => {
                    outcome_name = "timed_out";
                    telemetry::Call::model(state).timed_out("chat", None);
                }
                WorkOutcome::Interrupted => outcome_name = "interrupted",
                WorkOutcome::Done(Ok(_)) => outcome_name = "done",
                WorkOutcome::Done(Err(_)) => {}
            }
            operation_cancel.cancel();
            let cleanup = telemetry::cleanup(
                tracing::debug_span!("model_cleanup", outcome = Empty, error.type = Empty),
                telemetry::Call::model(state),
                None,
                state.limits.cleanup_timeout_ms,
                async {
                    let model = self.model.cleanup(state.id);
                    match &self.context_policy {
                        None => model.await,
                        Some((policy, _)) => {
                            let context = policy
                                .cleanup(state.id)
                                .instrument(tracing::debug_span!("context_cleanup"));
                            let (model, context) = tokio::join!(model, context);
                            model.and(context)
                        }
                    }
                },
            )
            .await;
            refund(state, reservation, started.elapsed());
            state.phase = Phase::Ready;
            // Reported tokens are charged even when the turn is then rejected, interrupted, timed out
            // or its cleanup fails. The response repeats the totals; it is not a second charge.
            state.usage.input_tokens = state.usage.input_tokens.saturating_add(usage.input);
            state.usage.output_tokens = state.usage.output_tokens.saturating_add(usage.output);
            let response_result = match outcome {
                WorkOutcome::Done(result) => result,
                WorkOutcome::Interrupted => {
                    commit(checkpoint, state, control).await?;
                    return Err(Error::Interrupted);
                }
                WorkOutcome::TimedOut => Err(Error::provider("model operation timed out")),
            };
            if let Turn::Compact(trigger) = turn {
                if is_expired(state) {
                    return settle(
                        self,
                        checkpoint,
                        state,
                        control,
                        Settlement::Stopped(StopReason::Expired),
                    )
                    .await;
                }
                cleanup
                    .map_err(|_| Error::provider("model cleanup timed out"))?
                    .map_err(provider_error)?;
                let summarized = self.record_compaction(
                    state,
                    sizes,
                    trigger.is_forced(),
                    &turn_skills,
                    response_result,
                )?;
                span.record("summarized", summarized);
                if (state.usage.input_tokens).saturating_add(state.usage.output_tokens)
                    > state.limits.max_tokens
                {
                    return settle(
                        self,
                        checkpoint,
                        state,
                        control,
                        Settlement::Stopped(StopReason::Tokens),
                    )
                    .await;
                }
                emit(state, control, ProgressKind::Compacted { summarized });
                return commit(checkpoint, state, control).await;
            }
            if is_expired(state) {
                if let Ok(response) = response_result {
                    // Retain the complete response even when expiry, cleanup or validation stops it.
                    state.pending_response = Some(response);
                }
                return settle(
                    self,
                    checkpoint,
                    state,
                    control,
                    Settlement::Stopped(StopReason::Expired),
                )
                .await;
            }
            let response = response_result?;
            // Retain the complete response without cloning so cleanup/validation failures keep it.
            state.pending_response = Some(response);
            cleanup
                .map_err(|_| Error::provider("model cleanup timed out"))?
                .map_err(provider_error)?;
            let checked =
                self.validate_response(state.pending_response.as_ref().expect("set above"), state)?;
            if state
                .usage
                .input_tokens
                .saturating_add(state.usage.output_tokens)
                > state.limits.max_tokens
            {
                return settle(
                    self,
                    checkpoint,
                    state,
                    control,
                    Settlement::Stopped(StopReason::Tokens),
                )
                .await;
            }
            match checked {
                CheckedResponse::Final(output) => {
                    (self.validate_output)(output).map_err(Error::model_output)?;
                    let output = output.clone();
                    let response = state.pending_response.take().expect("set above");
                    state.history.push(HistoryEntry::Exchange {
                        response,
                        results: vec![],
                    });
                    return settle(
                        self,
                        checkpoint,
                        state,
                        control,
                        Settlement::Completed(output),
                    )
                    .await;
                }
                CheckedResponse::Tools(calls) => {
                    let operations = calls
                        .iter()
                        .map(|call| {
                            let spec = self
                                .work(&call.name)
                                .expect("validated call")
                                .spec()
                                .clone();
                            let status = if spec.requires_approval {
                                OperationStatus::Approval
                            } else {
                                OperationStatus::Pending
                            };
                            Operation {
                                call: call.clone(),
                                spec,
                                idempotency_key: format!(
                                    "{}:{}:{}",
                                    state.id, state.usage.model_calls, call.id
                                ),
                                status,
                            }
                        })
                        .collect();
                    state.operations = operations;
                    state.phase = Phase::Tools;
                    commit(checkpoint, state, control).await
                }
            }
        }
        .instrument(span.clone())
        .await;
        span.record("gen_ai.usage.input_tokens", usage.input);
        span.record("gen_ai.usage.output_tokens", usage.output);
        span.record("response_bytes", response_bytes.max(bytes));
        if let Some(duration) = first_delta {
            span.record("time_to_first_delta_ms", telemetry::milliseconds(duration));
        }
        if result.is_err() && outcome_name == "done" {
            outcome_name = "rejected";
        }
        span.record("outcome", outcome_name);
        if outcome_name == "timed_out" {
            span.record("error.type", "timeout");
        } else if let Err(error) = &result {
            span.record("error.type", telemetry::error_type(error));
        }
        result
    }

    /// Appends the [`HistoryEntry::Compaction`] a summary request earned: the model's summary
    /// when its answer is usable, and otherwise one built from the entries it covers, so that a
    /// model that cannot summarize never leaves a conversation unable to continue. Returns
    /// whether the model's summary was used.
    ///
    /// A provider that failed has not shown that the model cannot summarize. Its error fails the
    /// turn as any model call's would, and the next run asks for the summary again: a lossy
    /// record is not worth making over an outage or a rate limit. Only its rejection of the
    /// summary request as too large is answered here, because asking again would not help.
    fn record_compaction(
        &self,
        state: &mut RunState,
        sizes: &mut Sizes,
        forced: bool,
        turn_skills: &TurnSkills,
        response: Result<ModelResponse>,
    ) -> Result<bool> {
        let window = (self.context_window.as_ref())
            .ok_or_else(|| Error::context("compaction needs a context window"))?;
        let floor = (self.cut_with(state, sizes, forced, turn_skills))
            .ok_or_else(|| Error::context("nothing is left to compact"))?;
        let (prior, history) = (&state.prior_context, &state.history);
        let answer = match response {
            Ok(response) => Some(response).filter(|response| response.tools.is_empty()),
            Err(Error::ContextOverflow(_)) => None,
            Err(error) => return Err(provider_error(error)),
        };
        let summary = answer.and_then(|response| {
            compaction::usable_summary(response.output.as_ref(), window.summary_max_bytes())
        });
        let summarized = summary.is_some();
        let summary = summary.unwrap_or_else(|| {
            compaction::fallback_summary(prior, history, floor, window.summary_max_bytes())
        });
        let kept = u32::try_from(prior.len() + history.len() - floor).unwrap_or(u32::MAX);
        state
            .history
            .push(HistoryEntry::Compaction { summary, kept });
        Ok(summarized)
    }

    fn validate_response<'a>(
        &self,
        response: &'a ModelResponse,
        state: &RunState,
    ) -> Result<CheckedResponse<'a>> {
        check_response_depth(response).map_err(Error::model_output)?;
        match (&response.output, response.tools.as_slice()) {
            (Some(output), []) => Ok(CheckedResponse::Final(output)),
            (None, tools) if !tools.is_empty() => {
                if tools.len() > state.limits.max_tool_calls as usize {
                    return Err(Error::model_output("tool batch exceeds call limit"));
                }
                let prior_calls: usize = state
                    .history
                    .iter()
                    .map(|entry| match entry {
                        HistoryEntry::Exchange { response, .. } => response.tools.len(),
                        _ => 0,
                    })
                    .sum();
                if prior_calls + tools.len() <= 16 {
                    for (index, call) in tools.iter().enumerate() {
                        if call.id.is_empty()
                            || call.id.len() > 256
                            || tools[..index].iter().any(|prev| prev.id == call.id)
                            || state.history.iter().any(|entry| match entry {
                                HistoryEntry::Exchange { response, .. } => {
                                    response.tools.iter().any(|prev| prev.id == call.id)
                                }
                                _ => false,
                            })
                        {
                            return Err(Error::model_output(
                                "tool call IDs must be unique and 1..256 bytes",
                            ));
                        }
                        let Some(work) = self.work(&call.name) else {
                            return Err(Error::model_output(format!("unknown tool {}", call.name)));
                        };
                        work.validate(&call.arguments)?;
                    }
                } else {
                    let mut ids: HashSet<&str> = HashSet::with_capacity(prior_calls + tools.len());
                    for entry in &state.history {
                        if let HistoryEntry::Exchange { response, .. } = entry {
                            ids.extend(response.tools.iter().map(|call| call.id.as_str()));
                        }
                    }
                    for call in tools {
                        if call.id.is_empty()
                            || call.id.len() > 256
                            || !ids.insert(call.id.as_str())
                        {
                            return Err(Error::model_output(
                                "tool call IDs must be unique and 1..256 bytes",
                            ));
                        }
                        let Some(work) = self.work(&call.name) else {
                            return Err(Error::model_output(format!("unknown tool {}", call.name)));
                        };
                        work.validate(&call.arguments)?;
                    }
                }
                Ok(CheckedResponse::Tools(tools))
            }
            _ => Err(Error::model_output(
                "model response must contain either final output or at least one tool call",
            )),
        }
    }
    async fn tool_batch(
        &self,
        state: &mut RunState,
        sizes: &mut Sizes,
        checkpoint: CommitTarget<'_>,
        control: &RunControl,
    ) -> Result<()> {
        complete_due_waits(state, checkpoint, control).await?;
        // Approval, user input and uncertainty stop the batch at a semantic boundary.
        if state
            .operations
            .iter()
            .any(|op| matches!(op.status, OperationStatus::Approval) || stops_dispatch(&op.status))
        {
            return Ok(());
        }
        loop {
            let startable = Startable::of(state);
            if startable.count == 0 {
                break;
            }
            if control.cancel.is_cancelled() || control.shutdown.is_cancelled() {
                return Err(Error::Interrupted);
            }
            if is_expired(state) {
                return settle(
                    self,
                    checkpoint,
                    state,
                    control,
                    Settlement::Stopped(StopReason::Expired),
                )
                .await;
            }
            // Every remaining call must fit the call budget before any of them starts. Resuming
            // children spends nothing more: each holds its own allocation.
            if startable.charged > 0
                && let Some(reason) = exhausted(state, false, startable.charged)
            {
                return settle(
                    self,
                    checkpoint,
                    state,
                    control,
                    Settlement::Stopped(reason),
                )
                .await;
            }
            if let Some(runtime) = self.skill_runtime(state, sizes) {
                crate::skill::scope_skill_runtime(
                    runtime,
                    self.tool_window(state, sizes, checkpoint, control, &startable),
                )
                .await?;
            } else {
                self.tool_window(state, sizes, checkpoint, control, &startable)
                    .await?;
            }
            if is_expired(state) {
                return settle(
                    self,
                    checkpoint,
                    state,
                    control,
                    Settlement::Stopped(StopReason::Expired),
                )
                .await;
            }
            if state.operations.iter().any(|op| stops_dispatch(&op.status))
                || !state.children.is_empty() && Startable::of(state).resume_only
            {
                return Ok(());
            }
        }
        let budget = self.result_budget(state, sizes);
        finish_tool_batch(state, checkpoint, control, budget).await
    }
    /// Runs runnable operations in declaration order through a sliding window of at most
    /// `max_parallel_tools` slots: the next operation starts as soon as a slot frees. Returns once
    /// nothing more can start and every started operation has finished and been recorded.
    ///
    /// Each commit records the outcomes finished since the previous one together with the
    /// `Dispatched` intent of the operations about to take their slots, so no operation runs
    /// before its intent is durable and no unstarted operation is committed as dispatched.
    ///
    /// A delegation takes a slot of its own, up to the subagents' `max_parallel`: its intent is
    /// the child's admission, and its execution drives the child, whose commits this window makes
    /// as commits of the run (see `subagent`). A window that only resumes children reserves
    /// nothing: they charge their own work.
    #[tracing::instrument(level = "debug", skip_all)]
    async fn tool_window(
        &self,
        state: &mut RunState,
        sizes: &mut Sizes,
        checkpoint: CommitTarget<'_>,
        control: &RunControl,
        startable: &Startable,
    ) -> Result<()> {
        let mut reservation = 0;
        if startable.charged > 0 {
            reservation = reserve(state).0;
            // Reserve before authorization too, so retries cannot replenish its active-work budget.
            commit(checkpoint, state, control).await?;
        }
        let mut window = Window::new(reservation);
        window.resume_only = startable.resume_only;
        window.result_budget = self.result_budget(state, sizes);
        let mut in_flight = None;
        loop {
            let mut admitted = if window.open {
                self.admit(state, control, &mut window, &mut in_flight)
                    .await
            } else {
                Vec::new()
            };
            let closing =
                in_flight.as_ref().is_none_or(FuturesUnordered::is_empty) && admitted.is_empty();
            if closing {
                // Nothing runs any more and nothing has an effect before the next commit, so the
                // refund rides on the commit of the last outcome instead of a commit of its own.
                window.refund(state);
            }
            if window.storage.is_none()
                && (window.unsaved || intends(&admitted) || closing && window.interrupted)
            {
                if !admitted.is_empty() {
                    let count = admitted.len();
                    emit(state, control, ProgressKind::ToolsStarted { count });
                }
                match commit(checkpoint, state, control).await {
                    Ok(()) => window.unsaved = false,
                    Err(error) => {
                        // Work whose intent is not durable never starts, and nothing new does.
                        window.revert(state, &mut admitted);
                        window.open = false;
                        window.storage = Some(error);
                    }
                }
            }
            if closing {
                break;
            }
            // A lone tool with nothing else running or waiting in the window runs directly without
            // allocating a `FuturesUnordered` queue.
            if in_flight.is_none()
                && admitted.len() == 1
                && matches!(admitted[0].start, Start::Tool(_))
                && (window.next >= state.operations.len() || window.sequential)
            {
                let admission = admitted.pop().expect("checked len == 1");
                let Start::Tool(tool) = admission.start else {
                    unreachable!("checked Start::Tool above");
                };
                let op = &state.operations[admission.index];
                let call = telemetry::Call::tool(state, admission.index);
                if matches!(admission.previous, OperationStatus::Dispatched) {
                    call.recovered(Some(&op.spec.name));
                }
                let max_output_bytes = window.give(state, admission.index);
                let op = &state.operations[admission.index];
                let context = ToolContext {
                    run_id: state.id,
                    call_id: op.call.id.clone(),
                    idempotency_key: op.idempotency_key.clone(),
                    cancel: CancellationToken::new(),
                    max_output_bytes,
                };
                let span = telemetry::tool_span(op, call);
                if !span.is_disabled() {
                    window.spans.push((admission.index, span.clone()));
                }
                let work = ToolExecution {
                    index: admission.index,
                    tool,
                    deadline: admission.deadline,
                    arguments: op.call.arguments.clone(),
                    context,
                    control,
                    cleanup_ms: state.limits.cleanup_timeout_ms,
                };
                window.running += 1;
                let finished = telemetry::instrument(
                    span,
                    (work, call),
                    |(work, _)| execute(work, Untraced),
                    |(work, call)| {
                        execute(
                            work,
                            Traced {
                                call,
                                cleanup: Span::none(),
                            },
                        )
                    },
                )
                .await;
                window.record(state, finished);
                continue;
            }
            let queue = in_flight.get_or_insert_with(FuturesUnordered::new);
            for admission in admitted {
                let op = &state.operations[admission.index];
                let call = telemetry::Call::tool(state, admission.index);
                if matches!(admission.previous, OperationStatus::Dispatched) {
                    call.recovered(Some(&op.spec.name));
                }
                let tool = match admission.start {
                    Start::Tool(tool) => tool,
                    Start::Child(child) => {
                        let future =
                            self.start_child(state, &mut window, control, admission.index, child);
                        queue.push(Either::Right(future));
                        window.running += 1;
                        continue;
                    }
                };
                let max_output_bytes = window.give(state, admission.index);
                let op = &state.operations[admission.index];
                let context = ToolContext {
                    run_id: state.id,
                    call_id: op.call.id.clone(),
                    idempotency_key: op.idempotency_key.clone(),
                    cancel: CancellationToken::new(),
                    max_output_bytes,
                };
                let span = telemetry::tool_span(op, call);
                if !span.is_disabled() {
                    window.spans.push((admission.index, span.clone()));
                }
                let work = ToolExecution {
                    index: admission.index,
                    tool,
                    deadline: admission.deadline,
                    arguments: op.call.arguments.clone(),
                    context,
                    control,
                    cleanup_ms: state.limits.cleanup_timeout_ms,
                };
                queue.push(telemetry::instrument(
                    span,
                    (work, call),
                    |(work, _)| execute(work, Untraced),
                    |(work, call)| {
                        execute(
                            work,
                            Traced {
                                call,
                                cleanup: Span::none(),
                            },
                        )
                    },
                ));
                window.running += 1;
            }
            // A storage failure never drops other live children. Drain and clean all of them first.
            match window.next(queue).await {
                Some(Event::Finished(finished)) => window.record(state, finished),
                Some(Event::Commit(request)) => {
                    subagent::commit_child(self, state, checkpoint, control, &mut window, request)
                        .await
                }
                None => {}
            }
        }
        window.result()
    }
    /// Fills free slots in declaration order. A `Sequential` operation waits for every earlier
    /// one to finish and holds the window alone. Admitted operations are authorized, counted,
    /// covered by the window's reservation and marked `Dispatched` in memory; the caller commits
    /// that intent before starting them. If dispatch stops, this round's admissions are undone.
    async fn admit<F: Future<Output = Finished>>(
        &self,
        state: &mut RunState,
        control: &RunControl,
        window: &mut Window,
        in_flight: &mut Option<FuturesUnordered<F>>,
    ) -> Vec<Admitted> {
        let mut admitted = Vec::new();
        let slots = state
            .limits
            .max_parallel_tools
            .saturating_add(self.subagents.as_ref().map_or(0, |s| s.max_parallel));
        while window.open && !window.sequential && window.running + admitted.len() < slots {
            let Some(index) =
                (window.next..state.operations.len()).find(|&i| window.startable(state, i))
            else {
                break;
            };
            let sequential = state.operations[index].spec.execution == Execution::Sequential;
            if sequential && window.running + admitted.len() > 0 {
                break;
            }
            match self
                .admit_one(state, control, window, in_flight, index, &admitted)
                .await
            {
                Admission::Start(admission) => {
                    window.next = index + 1;
                    window.sequential = sequential;
                    admitted.push(admission);
                }
                // Every slot of its kind is taken; it starts when one frees.
                Admission::Wait => break,
                // A delegation was answered without a child; move on.
                Admission::Skip => window.next = index + 1,
                Admission::Full => {
                    window.open = false;
                }
                Admission::Stop => {
                    window.open = false;
                    window.revert(state, &mut admitted);
                }
            }
        }
        admitted
    }
    async fn admit_one<F: Future<Output = Finished>>(
        &self,
        state: &mut RunState,
        control: &RunControl,
        window: &mut Window,
        in_flight: &mut Option<FuturesUnordered<F>>,
        index: usize,
        admitted: &[Admitted],
    ) -> Admission {
        if control.cancel.is_cancelled() || control.shutdown.is_cancelled() {
            window.interrupted = true;
            return Admission::Stop;
        }
        if is_expired(state) {
            return Admission::Stop;
        }
        let work = match self.recorded(&state.operations[index]) {
            Ok(work) => work,
            Err(error) => {
                window.failure = Some(error);
                return Admission::Stop;
            }
        };
        let delegation = match work {
            Work::Tool(_) if self.subagents.is_some() && !window.tool_slot(state, admitted) => {
                return Admission::Wait;
            }
            Work::Tool(_) => None,
            // A child that is resumed, waits for a slot or cannot be allocated is decided here.
            Work::Delegate(subagent) => {
                match subagent::prepare(self, state, window, index, subagent, admitted) {
                    Ok(()) => Some(subagent),
                    Err(admission) => return admission,
                }
            }
        };
        let Some(deadline) = window.cover(state) else {
            return Admission::Full;
        };
        if let Some(authorizer) = &self.authorizer {
            let mut finished = Vec::new();
            let authorization = authorize_beside(
                &**authorizer,
                state,
                &state.operations[index].call,
                deadline,
                control,
                in_flight,
                &mut finished,
            )
            .await;
            for finished in finished {
                window.record(state, finished);
            }
            let name = &state.operations[index].call.name;
            if matches!(authorization, WorkOutcome::TimedOut) {
                telemetry::Call::tool(state, index).timed_out("authorize_tool", Some(name));
            }
            match authorization {
                WorkOutcome::Done(Ok(true)) => {}
                WorkOutcome::Done(Ok(false)) => {
                    let denied = ErrorDetail::message(format!("authorization denied for {name}"));
                    window.failure = Some(Error::authorization(denied));
                    return Admission::Stop;
                }
                // Whatever the authorizer's error, it fails the run rather than its storage.
                WorkOutcome::Done(Err(error)) => {
                    let failed = ErrorDetail::caused_by("authorization failed", error);
                    window.failure = Some(Error::authorization(failed));
                    return Admission::Stop;
                }
                // Expiry settles the run once the window drains.
                WorkOutcome::TimedOut if is_expired(state) => return Admission::Stop,
                WorkOutcome::TimedOut => {
                    window.failure = Some(Error::authorization(ErrorDetail::message(
                        "authorization timed out",
                    )));
                    return Admission::Stop;
                }
                WorkOutcome::Interrupted => {
                    window.interrupted = true;
                    return Admission::Stop;
                }
            }
        } else {
            // Default `AllowAll`: keep the same coop yield, cancellation and deadline checks
            // without boxing an async trait future or polling `select!`.
            poll_fn(|cx| coop::poll_proceed(cx).map(drop)).await;
            if control.cancel.is_cancelled() || control.shutdown.is_cancelled() {
                window.interrupted = true;
                return Admission::Stop;
            }
            if deadline <= Instant::now() {
                telemetry::Call::tool(state, index)
                    .timed_out("authorize_tool", Some(&state.operations[index].call.name));
                if !is_expired(state) {
                    window.failure = Some(Error::authorization(ErrorDetail::message(
                        "authorization timed out",
                    )));
                }
                return Admission::Stop;
            }
        }
        // An outcome recorded during authorization may have stopped dispatch.
        if !window.open {
            return Admission::Stop;
        }
        if let Some(subagent) = delegation {
            return subagent::admit(self, state, window, index, subagent, admitted, deadline);
        }
        let Work::Tool(tool) = work else {
            unreachable!("a delegation was admitted above")
        };
        // Measure the operation's own timeout from now, after its authorization.
        let Some(deadline) = window.cover(state) else {
            return Admission::Full;
        };
        if state.usage.tool_calls >= state.limits.max_tool_calls {
            return Admission::Full;
        }
        let op = &mut state.operations[index];
        let previous = std::mem::replace(&mut op.status, OperationStatus::Dispatched);
        state.usage.tool_calls += 1;
        Admission::Start(Admitted {
            index,
            previous,
            sequential: op.spec.execution == Execution::Sequential,
            start: Start::Tool(tool.clone()),
            deadline,
        })
    }
}
/// Completes timer waits whose deadline has passed.
async fn complete_due_waits(
    state: &mut RunState,
    checkpoint: CommitTarget<'_>,
    control: &RunControl,
) -> Result<()> {
    let now = now_ms();
    let mut changed = false;
    for op in &mut state.operations {
        if matches!(op.status, OperationStatus::Waiting(WaitRequest::Until { unix_ms }) if unix_ms <= now)
        {
            op.status = OperationStatus::Complete(ToolResult {
                call_id: op.call.id.clone(),
                value: Value::Null,
                is_error: false,
            });
            changed = true;
        }
    }
    if changed {
        commit(checkpoint, state, control).await?;
    }
    Ok(())
}
/// Once every operation is complete, appends the exchange to history and returns to the model.
///
/// `budget` is the bytes of results the context window has room for. An exchange is always sent
/// whole, so one larger than the window could never be sent at all. The results of calls that
/// may have had an effect are always kept and are charged first: refusing one would invite the
/// model to repeat the effect. Read-only results are then kept in call order while they fit, and
/// one that does not is recorded as an error that tells the model how much room there is.
async fn finish_tool_batch(
    state: &mut RunState,
    checkpoint: CommitTarget<'_>,
    control: &RunControl,
    budget: Option<usize>,
) -> Result<()> {
    if !state
        .operations
        .iter()
        .all(|op| matches!(op.status, OperationStatus::Complete(_)))
    {
        return Ok(());
    }
    if state.pending_response.is_none() {
        return Err(Error::input("tool batch has no model response"));
    }
    let effect = |op: &Operation| op.spec.retry != RetryPolicy::ReadOnly;
    let mut left = budget.map(|budget| {
        let effects: usize = (state.operations.iter())
            .filter(|op| effect(op))
            .map(|op| match &op.status {
                OperationStatus::Complete(result) => encoded_len(&result.value),
                _ => unreachable!(),
            })
            .sum();
        budget.saturating_sub(effects)
    });
    let response = state
        .pending_response
        .take()
        .expect("checked pending_response above");
    let results = (state.operations.drain(..))
        .map(|op| {
            let is_effect = effect(&op);
            let OperationStatus::Complete(result) = op.status else {
                unreachable!()
            };
            let (Some(budget), Some(left)) = (budget, left.as_mut()) else {
                return result;
            };
            if is_effect {
                return result;
            }
            let bytes = encoded_len(&result.value);
            if bytes <= *left {
                *left -= bytes;
                return result;
            }
            ToolResult {
                call_id: result.call_id,
                value: Value::String(format!(
                    "the call finished, but its output of {bytes} bytes was not kept: the tool \
                     outputs of one turn may total {budget} bytes in this context window, and \
                     {left} bytes were left. Ask for less output, or make fewer calls at a time."
                )),
                is_error: true,
            }
        })
        .collect();
    state
        .history
        .push(HistoryEntry::Exchange { response, results });
    state.phase = Phase::Ready;
    commit(checkpoint, state, control).await
}

/// Drops oldest entries after any leading compaction so the remaining JSON array fits
/// `max_bytes`, keeping at least the leading compaction (if any) and the final entry. Returns the
/// index of the first droppable entry (0 or 1).
fn trim_summary_history(history: &mut Vec<&HistoryEntry>, max_bytes: usize) -> usize {
    let first = usize::from(matches!(
        history.first(),
        Some(HistoryEntry::Compaction { .. })
    ));
    if history.len() <= first + 1 {
        return first;
    }
    let last = history.len() - 1;
    let mut bytes = 2_usize
        .saturating_add(if first == 1 {
            encoded_len(history[0]).saturating_add(1)
        } else {
            0
        })
        .saturating_add(encoded_len(history[last]));
    let mut keep_from = last;
    if bytes <= max_bytes {
        for index in (first..last).rev() {
            let next = bytes
                .saturating_add(encoded_len(history[index]))
                .saturating_add(1);
            if next > max_bytes {
                break;
            }
            bytes = next;
            keep_from = index;
        }
    }
    if keep_from > first {
        history.drain(first..keep_from);
    }
    first
}
/// Not yet started in this process: never dispatched, or dispatched before a crash and safe to retry.
fn is_runnable(op: &Operation) -> bool {
    matches!(
        op.status,
        OperationStatus::Pending | OperationStatus::Dispatched
    )
}
/// Outcomes after which no further operation of the batch may start until they are resolved.
fn stops_dispatch(status: &OperationStatus) -> bool {
    matches!(
        status,
        OperationStatus::Waiting(_) | OperationStatus::Unknown { .. }
    )
}
/// Whether a round of admissions records new intent to commit before anything starts. Resuming
/// an admitted child changes nothing that is not already durable.
fn intends(admitted: &[Admitted]) -> bool {
    admitted
        .iter()
        .any(|admission| !matches!(admission.previous, OperationStatus::Child { .. }))
}
/// What the current batch can start, found in one pass over its operations.
struct Startable {
    /// Operations that can start now.
    count: usize,
    /// Of those, the ones that start a tool call or a delegation and count against
    /// `max_tool_calls`; resuming an admitted child does not.
    charged: u32,
    /// A child is blocked on approval, input, reconciliation or a timer. Like a waiting call it
    /// stops new dispatch, but children that can progress still resume.
    resume_only: bool,
}
impl Startable {
    fn of(state: &RunState) -> Self {
        let mut charged = 0_usize;
        let mut resumable = 0;
        let mut blocked = false;
        let mut now = None;
        for op in &state.operations {
            match op.status {
                OperationStatus::Pending | OperationStatus::Dispatched => charged += 1,
                OperationStatus::Child { run_id } => {
                    if subagent::resumable(state, run_id, *now.get_or_insert_with(now_ms)) {
                        resumable += 1;
                    } else {
                        blocked = true;
                    }
                }
                _ => {}
            }
        }
        if blocked {
            Self {
                count: resumable,
                charged: 0,
                resume_only: true,
            }
        } else {
            Self {
                count: charged + resumable,
                charged: u32::try_from(charged).unwrap_or(u32::MAX),
                resume_only: false,
            }
        }
    }
}

/// Whole milliseconds, rounded up, as active time is charged.
fn ceil_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

/// One sliding window of tool operations. Its reservation covers the wall-clock time from
/// `started` while any operation may be in flight, so overlapping work is charged once.
struct Window {
    started: Instant,
    /// Active milliseconds reserved from `started`, already included in `usage.active_ms`.
    reserved_ms: u64,
    /// Declaration-order position of the next operation to consider.
    next: usize,
    running: usize,
    /// A `Sequential` operation is admitted or running, so nothing else may start.
    sequential: bool,
    /// Further operations may still be admitted.
    open: bool,
    /// A child is blocked, so only children that can progress may start; see [`Startable`].
    resume_only: bool,
    /// Outcomes have been recorded since the last commit.
    unsaved: bool,
    interrupted: bool,
    /// An authorization failure that fails the run, or a contract difference that `drive`
    /// returns, once the window drains.
    failure: Option<Error>,
    storage: Option<Error>,
    /// Children running in this window, from the first one started.
    children: Option<ChildWindow>,
    spans: Vec<(usize, Span)>,
    /// Bytes of results the batch's exchange may record, with a context window.
    result_budget: Option<usize>,
    /// The output bytes given to each running tool call, by operation index.
    given: Vec<(usize, usize)>,
}
impl Window {
    fn new(reserved_ms: u64) -> Self {
        Self {
            started: Instant::now(),
            reserved_ms,
            next: 0,
            running: 0,
            sequential: false,
            open: true,
            resume_only: false,
            unsaved: false,
            interrupted: false,
            failure: None,
            storage: None,
            children: None,
            spans: Vec::new(),
            result_budget: None,
            given: Vec::new(),
        }
    }
    /// The output bytes the call at `index` may return, now that it starts: its even share of
    /// what the batch's results have left, given the results already recorded and the shares of
    /// calls still running, and never more than `max_tool_output_bytes`. Recorded results are
    /// durable, so a resumed batch gives the same room to what is left of it. A call that may
    /// have an effect is given the whole limit, since its result is always kept.
    fn give(&mut self, state: &RunState, index: usize) -> usize {
        let limit = state.limits.max_tool_output_bytes;
        let Some(budget) = self.result_budget else {
            return limit;
        };
        if state.operations[index].spec.retry != RetryPolicy::ReadOnly {
            self.given.push((index, 0));
            return limit;
        }
        let given: usize = self.given.iter().map(|(_, bytes)| bytes).sum();
        let mut recorded = 0;
        let mut waiting = 0_usize;
        for (other, op) in state.operations.iter().enumerate() {
            match &op.status {
                OperationStatus::Complete(result) => recorded += encoded_len(&result.value),
                _ if self.given.iter().any(|(running, _)| *running == other) => {}
                _ => waiting += 1,
            }
        }
        let share = budget.saturating_sub(recorded + given) / waiting.max(1);
        let bytes = share.min(limit);
        self.given.push((index, bytes));
        bytes
    }
    /// Whether the operation at `index` can start in this window.
    fn startable(&self, state: &RunState, index: usize) -> bool {
        let op = &state.operations[index];
        match op.status {
            OperationStatus::Child { run_id } => subagent::resumable(state, run_id, now_ms()),
            _ => !self.resume_only && is_runnable(op),
        }
    }
    /// Extends the reservation so that an operation starting now can use its whole timeout and
    /// cleanup allowance, as far as the active budget allows. Returns that operation's deadline,
    /// or `None` when the budget leaves it no time. The extension becomes durable with the commit
    /// that records the operation's intent, before the operation starts.
    fn cover(&mut self, state: &mut RunState) -> Option<Instant> {
        let timeout_ms = state.limits.operation_timeout_ms;
        let cleanup_ms = state.limits.cleanup_timeout_ms;
        let now = Instant::now();
        let wanted = ceil_ms(now.duration_since(self.started))
            .saturating_add(timeout_ms)
            .saturating_add(cleanup_ms);
        if wanted > self.reserved_ms {
            let available = state
                .limits
                .active_budget_ms
                .saturating_sub(state.usage.active_ms);
            let extra = (wanted - self.reserved_ms).min(available);
            self.reserved_ms += extra;
            state.usage.active_ms += extra;
        }
        let work_end =
            self.started + Duration::from_millis(self.reserved_ms.saturating_sub(cleanup_ms));
        let deadline = work_deadline(state, now, timeout_ms).min(work_end);
        (deadline > now).then_some(deadline)
    }
    fn take_span(&mut self, index: usize) -> Span {
        self.spans
            .iter()
            .position(|(i, _)| *i == index)
            .map(|position| self.spans.swap_remove(position).1)
            .unwrap_or_else(Span::none)
    }
    fn record_span(
        &mut self,
        op: &Operation,
        index: usize,
        call: telemetry::Call,
        bytes: Option<usize>,
    ) {
        let span = self.take_span(index);
        telemetry::record_operation(&span, op, call, bytes);
    }
    fn record(&mut self, state: &mut RunState, finished: Finished) {
        let index = match &finished {
            Finished::Tool { index, .. } | Finished::Child { index, .. } => *index,
        };
        self.given.retain(|(running, _)| *running != index);
        let (index, outcome, cleanup) = match finished {
            Finished::Tool {
                index,
                outcome,
                cleanup,
            } => (index, outcome, cleanup),
            Finished::Child { index, result } => {
                self.record_span(
                    &state.operations[index],
                    index,
                    telemetry::Call::tool(state, index),
                    None,
                );
                return self.record_child(state, index, result);
            }
        };
        if matches!(outcome, WorkOutcome::Interrupted) {
            self.interrupted = true;
        }
        let call = telemetry::Call::tool(state, index);
        let span = self.take_span(index);
        let op = &mut state.operations[index];
        let (status, bytes) = outcome_status(
            op,
            outcome,
            cleanup,
            state.limits.max_tool_output_bytes,
            !span.is_disabled(),
        );
        op.status = status;
        telemetry::record_operation(&span, op, call, bytes);
        if self.interrupted || stops_dispatch(&op.status) {
            self.open = false;
        }
        if op.spec.execution == Execution::Sequential {
            self.sequential = false;
        }
        self.running -= 1;
        self.unsaved = true;
    }
    /// Undoes admissions whose intent was never committed. Those operations never started.
    fn revert(&mut self, state: &mut RunState, admitted: &mut Vec<Admitted>) {
        // In reverse, so each child admitted in this round is the last one when it is removed.
        for admission in admitted.drain(..).rev() {
            if let Start::Child(child) = admission.start {
                if matches!(admission.previous, OperationStatus::Child { .. }) {
                    continue;
                }
                subagent::unadmit(state, child);
            }
            state.operations[admission.index].status = admission.previous;
            state.usage.tool_calls -= 1;
            if admission.sequential {
                self.sequential = false;
            }
        }
    }
    /// Charges the wall-clock time the window was open and returns the rest of its reservation.
    /// Time in which only children ran is theirs: each child charges its own work.
    fn refund(&self, state: &mut RunState) {
        let idle = self.children.as_ref().map_or(Duration::ZERO, |c| c.idle);
        refund(
            state,
            self.reserved_ms,
            self.started.elapsed().saturating_sub(idle),
        );
    }
    fn result(self) -> Result<()> {
        if let Some(error) = self.storage {
            return Err(error);
        }
        if self.interrupted {
            return Err(Error::Interrupted);
        }
        self.failure.map_or(Ok(()), Err)
    }
    /// The next operation to finish or, while children run, the next child commit to make.
    async fn next<F: Future<Output = Finished>>(
        &mut self,
        in_flight: &mut FuturesUnordered<F>,
    ) -> Option<Event> {
        let Some(children) = &mut self.children else {
            return in_flight.next().await.map(Event::Finished);
        };
        // Children stop when the run cannot go on: cancelled if it fails, stopped otherwise.
        if self.failure.as_ref().is_some_and(Error::fails_run) {
            children.cancel.cancel();
        } else if self.failure.is_some() || self.storage.is_some() {
            children.shutdown.cancel();
        }
        children.next(in_flight, self.running).await
    }
}
/// What a window waits for next.
enum Event {
    Finished(Finished),
    Commit(subagent::ChildCommit),
}
/// An operation marked `Dispatched` in memory, waiting for its intent to be committed.
struct Admitted {
    index: usize,
    previous: OperationStatus,
    sequential: bool,
    start: Start,
    deadline: Instant,
}
/// What an admission starts once its intent is durable.
enum Start {
    Tool(Arc<dyn Tool>),
    /// The child at this index of `RunState::children`: just admitted, or resumed when the
    /// operation already was `Child`.
    Child(usize),
}
enum Admission {
    Start(Admitted),
    /// Every slot for this kind of operation is taken.
    Wait,
    /// The operation was answered without starting anything.
    Skip,
    /// The active budget leaves no time for another operation in this window.
    Full,
    /// Nothing more may start; this round's admissions are undone.
    Stop,
}
enum Finished {
    Tool {
        index: usize,
        outcome: WorkOutcome<ToolOutput<Value>>,
        cleanup: std::result::Result<Result<()>, tokio::time::error::Elapsed>,
    },
    /// A child's execution returned: it settled, it is blocked, or it was stopped.
    Child { index: usize, result: Result<()> },
}
struct ToolExecution<'a> {
    index: usize,
    tool: Arc<dyn Tool>,
    deadline: Instant,
    arguments: Value,
    context: ToolContext,
    control: &'a RunControl,
    cleanup_ms: u64,
}
trait ExecutionTrace: Send {
    type Cleanup<F: Future + Send>: Future<Output = F::Output> + Send;
    fn finished(&self, outcome: &WorkOutcome<ToolOutput<Value>>, spec: &ToolSpec);
    fn cleanup<F: Future + Send>(&mut self, future: F) -> Self::Cleanup<F>;
    fn cleaned(
        &self,
        result: &std::result::Result<Result<()>, tokio::time::error::Elapsed>,
        spec: &ToolSpec,
        timeout_ms: u64,
    );
}
struct Untraced;
impl ExecutionTrace for Untraced {
    type Cleanup<F: Future + Send> = F;
    fn finished(&self, _: &WorkOutcome<ToolOutput<Value>>, _: &ToolSpec) {}
    fn cleanup<F: Future + Send>(&mut self, future: F) -> F {
        future
    }
    fn cleaned(
        &self,
        _: &std::result::Result<Result<()>, tokio::time::error::Elapsed>,
        _: &ToolSpec,
        _: u64,
    ) {
    }
}
struct Traced {
    call: telemetry::Call,
    cleanup: Span,
}
impl ExecutionTrace for Traced {
    type Cleanup<F: Future + Send> = tracing::instrument::Instrumented<F>;
    fn finished(&self, outcome: &WorkOutcome<ToolOutput<Value>>, spec: &ToolSpec) {
        if matches!(outcome, WorkOutcome::TimedOut) {
            self.call.timed_out("execute_tool", Some(&spec.name));
        }
    }
    fn cleanup<F: Future + Send>(&mut self, future: F) -> Self::Cleanup<F> {
        self.cleanup = tracing::debug_span!("tool_cleanup", outcome = Empty, error.type = Empty);
        future.instrument(self.cleanup.clone())
    }
    fn cleaned(
        &self,
        result: &std::result::Result<Result<()>, tokio::time::error::Elapsed>,
        spec: &ToolSpec,
        timeout_ms: u64,
    ) {
        telemetry::record_cleanup(
            &self.cleanup,
            self.call,
            Some(&spec.name),
            timeout_ms,
            result,
        );
    }
}
/// Executes one admitted operation, then always runs its cleanup. Only the observer varies;
/// the zero-sized observer keeps the untraced future's allocation layout compact.
async fn execute(work: ToolExecution<'_>, mut trace: impl ExecutionTrace) -> Finished {
    let ToolExecution {
        index,
        tool,
        deadline,
        arguments,
        context,
        control,
        cleanup_ms,
    } = work;
    let _cancel_guard = context.cancel.clone().drop_guard();
    let outcome = run_work(tool.execute(arguments, context.clone()), deadline, control).await;
    trace.finished(&outcome, tool.spec());
    context.cancel.cancel();
    let cleanup = trace
        .cleanup(timeout_work(cleanup_ms, tool.cleanup(context)))
        .await;
    trace.cleaned(&cleanup, tool.spec(), cleanup_ms);
    Finished::Tool {
        index,
        outcome,
        cleanup,
    }
}
/// Authorizes one call while the operations already in flight keep running. Their outcomes are
/// buffered, because recording them needs the state the authorizer is reading.
async fn authorize_beside<F: Future<Output = Finished>>(
    authorizer: &dyn Authorizer,
    state: &RunState,
    call: &ToolCall,
    deadline: Instant,
    control: &RunControl,
    in_flight: &mut Option<FuturesUnordered<F>>,
    finished: &mut Vec<Finished>,
) -> WorkOutcome<bool> {
    let mut authorization = std::pin::pin!(run_work(
        authorizer.authorize(state, call),
        deadline,
        control
    ));
    let Some(in_flight) = in_flight.as_mut().filter(|queue| !queue.is_empty()) else {
        return authorization.await;
    };
    loop {
        tokio::select! {
            outcome = &mut authorization => return outcome,
            Some(done) = in_flight.next(), if !in_flight.is_empty() => finished.push(done),
        }
    }
}
fn outcome_status(
    op: &Operation,
    outcome: WorkOutcome<ToolOutput<Value>>,
    cleanup: std::result::Result<Result<()>, tokio::time::error::Elapsed>,
    max_bytes: usize,
    record_bytes: bool,
) -> (OperationStatus, Option<usize>) {
    let interrupted = matches!(outcome, WorkOutcome::Interrupted);
    let mut value = match outcome {
        WorkOutcome::Done(result) => result,
        WorkOutcome::TimedOut => Err(Error::tool("tool operation timed out")),
        WorkOutcome::Interrupted => Err(Error::Interrupted),
    };
    if let Err(error) = cleanup
        .map_err(|_| Error::tool("tool cleanup timed out"))
        .and_then(|v| v)
    {
        value = Err(error);
    }
    let status = match value {
        Ok(output) => match output_status(op, output, max_bytes) {
            Ok((status, bytes)) => return (status, Some(bytes)),
            Err(message) => failure_status(op, &message, max_bytes, false),
        },
        Err(error) => failure_status(
            op,
            &error.to_string(),
            max_bytes,
            interrupted || matches!(error, Error::Interrupted),
        ),
    };
    let bytes = match &status {
        OperationStatus::Complete(result) if record_bytes => Some(encoded_len(&result.value)),
        _ => None,
    };
    (status, bytes)
}

/// Records a returned output, or explains why it cannot be recorded. Never returns early, so an
/// unencodable output cannot drop the outcomes of sibling operations still in flight.
fn output_status(
    op: &Operation,
    output: ToolOutput<Value>,
    max_bytes: usize,
) -> std::result::Result<(OperationStatus, usize), String> {
    let fits = |len: usize| {
        if len <= max_bytes {
            Ok(len)
        } else {
            Err("tool output exceeds byte limit".to_owned())
        }
    };
    let result = |value, is_error| {
        OperationStatus::Complete(ToolResult {
            call_id: op.call.id.clone(),
            value,
            is_error,
        })
    };
    Ok(match output {
        ToolOutput::Complete(value) => {
            check_json_depth(&value).map_err(str::to_owned)?;
            let bytes = fits(encoded_len(&value))?;
            (result(value, false), bytes)
        }
        ToolOutput::Failed(value) => {
            check_json_depth(&value).map_err(str::to_owned)?;
            let bytes = fits(encoded_len(&value))?;
            (result(value, true), bytes)
        }
        ToolOutput::Wait(wait) => {
            let bytes = fits(encoded_len(&wait))?;
            (OperationStatus::Waiting(wait), bytes)
        }
    })
}
fn failure_status(
    op: &Operation,
    message: &str,
    max_bytes: usize,
    interrupted: bool,
) -> OperationStatus {
    if interrupted && op.spec.retry != RetryPolicy::Never {
        OperationStatus::Dispatched
    } else if op.spec.retry != RetryPolicy::ReadOnly {
        OperationStatus::Unknown {
            reason: truncate(message, max_bytes),
        }
    } else {
        OperationStatus::Complete(ToolResult {
            call_id: op.call.id.clone(),
            value: Value::String(truncate(message, max_bytes.saturating_sub(2) / 6)),
            is_error: true,
        })
    }
}
fn uncertain_dispatched(state: &mut RunState, reason: &str) {
    let call = telemetry::Call::model(state);
    for (index, op) in state.operations.iter_mut().enumerate() {
        if matches!(op.status, OperationStatus::Dispatched) {
            op.status = OperationStatus::Unknown {
                reason: reason.into(),
            };
            telemetry::unknown(
                &Span::none(),
                op,
                telemetry::Call {
                    index: Some(index),
                    ..call
                },
            );
        }
    }
}
fn truncate(value: &str, max: usize) -> String {
    let mut end = value.len().min(max);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}
/// Raises an attempt's usage to a cumulative snapshot. A decrease fails the turn after keeping
/// the higher of each count, so nothing already reported goes uncharged.
fn record_usage(usage: &mut crate::TokenUsage, reported: &crate::TokenUsage) -> Result<()> {
    let decreased = reported.input < usage.input || reported.output < usage.output;
    usage.input = usage.input.max(reported.input);
    usage.output = usage.output.max(reported.output);
    if decreased {
        return Err(Error::provider("model usage snapshot decreased"));
    }
    Ok(())
}
/// A model's error, as the provider failure it is to the run, keeping it as the cause. One that
/// already is a provider failure, or its rejection of a request as too large, is kept as it is.
fn provider_error(error: Error) -> Error {
    match error {
        Error::Provider(_) | Error::ContextOverflow(_) => error,
        error => Error::provider(error),
    }
}
fn bounded_error(error: &Error, max: usize) -> String {
    truncate(&error.to_string(), max)
}
fn exhausted(state: &RunState, model: bool, tools: u32) -> Option<StopReason> {
    if u128::from(state.usage.active_ms) + u128::from(state.limits.cleanup_timeout_ms)
        >= u128::from(state.limits.active_budget_ms)
    {
        return Some(StopReason::ActiveBudget);
    }
    if u128::from(state.usage.input_tokens) + u128::from(state.usage.output_tokens)
        >= u128::from(state.limits.max_tokens)
    {
        return Some(StopReason::Tokens);
    }
    if model && state.usage.model_calls >= state.limits.max_model_calls {
        return Some(StopReason::ModelCalls);
    }
    if u64::from(state.usage.tool_calls) + u64::from(tools) > u64::from(state.limits.max_tool_calls)
    {
        return Some(StopReason::ToolCalls);
    }
    None
}
fn is_expired(state: &RunState) -> bool {
    state
        .expires_at_ms
        .is_some_and(|deadline| deadline <= now_ms())
}
fn work_deadline(state: &RunState, started: Instant, work_ms: u64) -> Instant {
    let remaining_ms = state
        .expires_at_ms
        .map(|expires| expires.saturating_sub(now_ms()))
        .unwrap_or(u64::MAX);
    started + Duration::from_millis(work_ms.min(remaining_ms))
}
/// Reserves active time for one operation and its cleanup: `(reservation, work)` milliseconds.
/// Callers check [`exhausted`] first, which guarantees work: it stops a run once the budget
/// cannot cover `cleanup_timeout_ms`, and `build` requires a positive `operation_timeout_ms`.
fn reserve(state: &mut RunState) -> (u64, u64) {
    let remaining = state
        .limits
        .active_budget_ms
        .saturating_sub(state.usage.active_ms);
    let reservation = remaining.min(
        state
            .limits
            .operation_timeout_ms
            .saturating_add(state.limits.cleanup_timeout_ms),
    );
    let work = reservation.saturating_sub(state.limits.cleanup_timeout_ms);
    debug_assert!(work > 0, "exhausted() is checked before every reservation");
    state.usage.active_ms = state.usage.active_ms.saturating_add(reservation);
    (reservation, work)
}
fn refund(state: &mut RunState, reservation: u64, elapsed: Duration) {
    let charged = u64::try_from(elapsed.as_nanos().div_ceil(1_000_000))
        .unwrap_or(u64::MAX)
        .min(reservation);
    state.usage.active_ms = state.usage.active_ms.saturating_sub(reservation - charged);
}
/// Best-effort and non-blocking: a closed or full channel drops the event. Events are not
/// counted or retained in run state.
#[inline]
fn emit(state: &RunState, control: &RunControl, kind: ProgressKind) {
    if let Some(sender) = &control.events {
        let _ = sender.try_send(ProgressEvent {
            run_id: state.id,
            parent_run_id: state.parent.as_ref().map(|parent| parent.run_id),
            kind,
        });
    }
}
async fn commit(
    checkpoint: CommitTarget<'_>,
    state: &mut RunState,
    control: &RunControl,
) -> Result<()> {
    let span = tracing::debug_span!("commit", revision = Empty);
    match checkpoint {
        CommitTarget::Memory => {
            let _entered = (!span.is_disabled()).then(|| span.enter());
            let revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| Error::storage("revision counter overflowed"))?;
            span.record("revision", revision);
            state.revision = revision;
            emit(state, control, ProgressKind::Committed { revision });
            Ok(())
        }
        CommitTarget::Checkpoint(checkpoint) => {
            async {
                let outcome = checkpoint
                    .commit(state)
                    .await
                    .map_err(|error| match error {
                        Error::Stale | Error::Storage(_) | Error::Incompatible(_) => error,
                        // Whatever else a checkpoint reports, the commit failed and the run is unchanged.
                        error => Error::storage(error),
                    })?;
                span.record("revision", outcome.revision);
                state.apply_commit(outcome)?;
                emit(
                    state,
                    control,
                    ProgressKind::Committed {
                        revision: state.revision,
                    },
                );
                Ok(())
            }
            .instrument(span.clone())
            .await
        }
    }
}

impl RunState {
    /// Applies a [`CommitOutcome`] returned by [`Checkpoint::commit`] to this state, checking that
    /// `revision` advanced and that any steering [`CommitEffect`] is legal at the current phase.
    pub fn apply_commit(&mut self, outcome: CommitOutcome) -> Result<()> {
        if outcome.revision <= self.revision {
            return Err(Error::storage(
                "checkpoint did not advance the run revision",
            ));
        }
        let boundary = Boundary::of(self);
        match (boundary, outcome.effect) {
            (_, CommitEffect::Unchanged) => {}
            (Boundary::Apply, CommitEffect::Steered(entries))
                if entries
                    .iter()
                    .all(|entry| matches!(entry, HistoryEntry::Steering { .. })) =>
            {
                self.history.extend(entries);
            }
            (Boundary::Reopen, CommitEffect::Reopened) => {
                self.phase = Phase::Ready;
            }
            _ => {
                return Err(Error::storage(
                    "checkpoint returned an effect beyond what its contract allows",
                ));
            }
        }
        self.revision = outcome.revision;
        Ok(())
    }
}

/// A validated model response, carrying either a final answer or a non-empty tool batch.
enum CheckedResponse<'a> {
    Final(&'a Value),
    Tools(&'a [ToolCall]),
}
#[tracing::instrument(level = "debug", skip_all)]
async fn settle(
    definition: &Definition,
    checkpoint: CommitTarget<'_>,
    state: &mut RunState,
    control: &RunControl,
    settlement: Settlement,
) -> Result<()> {
    uncertain_dispatched(state, "execution settled without a recorded tool outcome");
    // A run completes only after its tool batch, so every child has settled and a completion
    // that steering reopens has cancelled nothing.
    debug_assert!(
        !matches!(settlement, Settlement::Completed(_))
            || state.children.iter().all(|child| child.state.is_terminal())
    );
    // A settled run owns no unsettled children; their work stopped with the last window.
    crate::children::cancel_unsettled(state, |state, index| {
        subagent::result_mapper(definition, state, index)
    });
    state.phase = Phase::Settled(settlement);
    commit(checkpoint, state, control).await?;
    // A completion that queued steering reopened is not a settlement; the drive loop goes on.
    if state.is_terminal() {
        emit(state, control, ProgressKind::Settled);
    }
    Ok(())
}
enum WorkOutcome<T> {
    Done(Result<T>),
    TimedOut,
    Interrupted,
}
/// Bounds `future` by `timeout_ms` without registering on the Tokio timer when the future
/// finishes on its first poll (as default no-op cleanups do).
pub(crate) async fn timeout_work<T>(
    timeout_ms: u64,
    future: impl std::future::Future<Output = T>,
) -> std::result::Result<T, tokio::time::error::Elapsed> {
    let mut future = pin!(future);
    if let Poll::Ready(result) = futures::poll!(future.as_mut()) {
        return Ok(result);
    }
    tokio::time::timeout(Duration::from_millis(timeout_ms), future).await
}
async fn run_work<T>(
    future: impl std::future::Future<Output = Result<T>>,
    deadline: Instant,
    control: &RunControl,
) -> WorkOutcome<T> {
    // As `select!` does: a task that is out of budget yields before it starts more work.
    poll_fn(|cx| coop::poll_proceed(cx).map(drop)).await;
    if control.cancel.is_cancelled() || control.shutdown.is_cancelled() {
        return WorkOutcome::Interrupted;
    }
    if deadline <= Instant::now() {
        return WorkOutcome::TimedOut;
    }
    // Most in-process work is ready at its first poll, and then never registers for cancellation
    // or with the timer.
    let mut future = pin!(future);
    if let Poll::Ready(result) = futures::poll!(future.as_mut()) {
        return WorkOutcome::Done(result);
    }
    tokio::select! { biased;
        _ = control.cancel.cancelled() => WorkOutcome::Interrupted,
        _ = control.shutdown.cancelled() => WorkOutcome::Interrupted,
        _ = tokio::time::sleep_until(deadline) => WorkOutcome::TimedOut,
        result = future => WorkOutcome::Done(result),
    }
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;
    #[test]
    fn recorded_tool_output_is_encoded_once() {
        for output in [
            ToolOutput::Complete(json!("output")),
            ToolOutput::Failed(json!("failure")),
            ToolOutput::Wait(WaitRequest::Input {
                prompt: "input".into(),
            }),
        ] {
            let expected = match &output {
                ToolOutput::Complete(value) | ToolOutput::Failed(value) => {
                    serde_json::to_vec(value).unwrap().len()
                }
                ToolOutput::Wait(wait) => serde_json::to_vec(wait).unwrap().len(),
            };
            let agent = Agent::builder("encoding", Arc::new(crate::ScriptedModel::new(vec![])))
                .build()
                .unwrap();
            let mut state = agent
                .new_run("conversation", json!("input"), &[], None)
                .unwrap();
            let spec = ToolSpec::new("tool", "1");
            state.operations.push(Operation {
                call: ToolCall {
                    id: "id".into(),
                    name: "tool".into(),
                    arguments: Value::Null,
                },
                spec,
                idempotency_key: "key".into(),
                status: OperationStatus::Dispatched,
            });
            let capture = crate::tracing_capture::Capture::default();
            tracing::subscriber::with_default(capture.clone(), || {
                let mut window = Window::new(0);
                window.running = 1;
                window.spans.push((
                    0,
                    telemetry::tool_span(&state.operations[0], telemetry::Call::tool(&state, 0)),
                ));
                let encodings = crate::context::count_encodings(|| {
                    window.record(
                        &mut state,
                        Finished::Tool {
                            index: 0,
                            outcome: WorkOutcome::Done(Ok(output)),
                            cleanup: Ok(Ok(())),
                        },
                    )
                });
                assert_eq!(encodings, 1, "recording output repeated its JSON encoding");
            });
            assert_eq!(
                capture.0.lock().unwrap().spans[0].fields["output_bytes"],
                expected.to_string()
            );
        }
    }
    #[test]
    fn failed_tool_outputs_are_only_encoded_for_an_enabled_span() {
        for traced in [false, true] {
            for fault in 0..3 {
                let agent = Agent::builder("encoding", Arc::new(crate::ScriptedModel::new(vec![])))
                    .build()
                    .unwrap();
                let mut state = agent
                    .new_run("conversation", json!("input"), &[], None)
                    .unwrap();
                state.operations.push(Operation {
                    call: ToolCall {
                        id: "id".into(),
                        name: "tool".into(),
                        arguments: Value::Null,
                    },
                    spec: ToolSpec::new("tool", "1").with_retry(RetryPolicy::ReadOnly),
                    idempotency_key: "key".into(),
                    status: OperationStatus::Dispatched,
                });
                let capture = crate::tracing_capture::Capture::default();
                let dispatch = if traced {
                    tracing::Dispatch::new(capture.clone())
                } else {
                    tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
                };
                tracing::dispatcher::with_default(&dispatch, || {
                    let mut window = Window::new(0);
                    window.running = 1;
                    if traced {
                        window.spans.push((
                            0,
                            telemetry::tool_span(
                                &state.operations[0],
                                telemetry::Call::tool(&state, 0),
                            ),
                        ));
                    }
                    let outcome = if fault == 0 {
                        WorkOutcome::TimedOut
                    } else if fault == 1 {
                        WorkOutcome::Done(Err(Error::tool("failure")))
                    } else {
                        WorkOutcome::Done(Ok(ToolOutput::Complete(json!("result"))))
                    };
                    let cleanup = if fault == 2 {
                        Ok(Err(Error::tool("cleanup")))
                    } else {
                        Ok(Ok(()))
                    };
                    let encodings = crate::context::count_encodings(|| {
                        window.record(
                            &mut state,
                            Finished::Tool {
                                index: 0,
                                outcome,
                                cleanup,
                            },
                        )
                    });
                    assert_eq!(
                        encodings,
                        usize::from(traced),
                        "failure encoding must depend on a recorded span"
                    );
                });
                if traced {
                    assert!(
                        capture.0.lock().unwrap().spans[0]
                            .fields
                            .contains_key("output_bytes")
                    );
                }
            }
        }
    }

    #[test]
    fn no_window_turn_skips_prompt_estimation() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        for n in [100, 1_000] {
            let model = crate::ScriptedModel::new(vec![ModelResponse::final_output(json!("ok"))]);
            let agent = Agent::builder("test", Arc::new(model)).build().unwrap();
            let prior = vec![HistoryEntry::Input(json!("earlier")); n];
            let mut run = agent.new_run("c", json!("hello"), &prior, None).unwrap();
            let count = crate::context::count_encodings(|| {
                runtime
                    .block_on(agent.drive(&mut run, &MemoryCheckpoint, RunControl::default()))
                    .unwrap();
            });
            assert!(run.is_terminal());
            // Context selection encodes each prior entry once; prompt estimation would add a
            // second pass (~2*n encodings).
            assert!(
                count <= n + 8,
                "prior entries {n}: expected no prompt-estimation pass, got {count} encodings"
            );
        }
    }

    #[test]
    fn a_run_measures_each_prior_entry_once_however_many_turns_it_takes() {
        const ROUNDS: usize = 4;
        let encodings = |prior: usize| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            let mut responses: Vec<_> = (0..ROUNDS)
                .map(|round| {
                    ModelResponse::tools(vec![ToolCall {
                        id: format!("call-{round}"),
                        name: "echo".into(),
                        arguments: json!(null),
                    }])
                })
                .collect();
            responses.push(ModelResponse::final_output(json!("done")));
            let echo = crate::typed_tool::<Value, Value, _, _>(
                ToolSpec::new("echo", "1").with_retry(RetryPolicy::ReadOnly),
                |value, _| async move { Ok(ToolOutput::Complete(value)) },
            );
            let agent = Agent::builder("test", Arc::new(crate::ScriptedModel::new(responses)))
                .tools(vec![echo])
                .build()
                .unwrap();
            let prior = vec![HistoryEntry::Input(json!("earlier")); prior];
            let mut conversation = Conversation::with_history(prior);
            crate::context::count_encodings(|| {
                let _: Value = runtime
                    .block_on(agent.run(&mut conversation, json!("go")))
                    .unwrap();
            })
        };
        assert_eq!(encodings(300) - encodings(100), 200);
    }

    #[test]
    fn ready_work_never_reaches_the_timer_and_a_stop_wins_before_work_starts() {
        // This runtime has no timer, so registering with one would panic.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let unstarted = || poll_fn(|_| -> Poll<Result<()>> { panic!("work was started") });
            let later = Instant::now() + Duration::from_secs(60);
            let control = RunControl::default();
            assert!(matches!(
                run_work(async { Ok(1) }, later, &control).await,
                WorkOutcome::Done(Ok(1))
            ));
            assert!(matches!(
                run_work(unstarted(), Instant::now(), &control).await,
                WorkOutcome::TimedOut
            ));
            control.cancel.cancel();
            assert!(matches!(
                run_work(unstarted(), later, &control).await,
                WorkOutcome::Interrupted
            ));
            assert_eq!(timeout_work(1_000, async { 7_u32 }).await, Ok(7));
        });
    }

    #[test]
    fn stream_borrowed_receives_history_without_calling_owned_stream() {
        struct BorrowedOnly;
        #[async_trait]
        impl Model for BorrowedOnly {
            async fn stream(
                &self,
                _: crate::ModelRequest,
                _: CancellationToken,
            ) -> Result<crate::ModelStream> {
                panic!("engine should call stream_borrowed instead of cloning into stream")
            }
            async fn stream_borrowed(
                &self,
                request: ModelRequestRef<'_>,
                _: CancellationToken,
            ) -> Result<crate::ModelStream> {
                assert_eq!(request.history.len(), 2);
                assert_eq!(request.history[0], &HistoryEntry::Input(json!("earlier")));
                assert_eq!(request.history[1], &HistoryEntry::Input(json!("now")));
                let event = ModelEvent::Response(ModelResponse::final_output(json!("ok")));
                Ok(Box::pin(futures::stream::iter([Ok(event)])))
            }
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let agent = Agent::builder("borrowed", Arc::new(BorrowedOnly))
            .build()
            .unwrap();
        let mut conversation =
            Conversation::with_history(vec![HistoryEntry::Input(json!("earlier"))]);
        let answer: Value = runtime
            .block_on(agent.run(&mut conversation, json!("now")))
            .unwrap();
        assert_eq!(answer, json!("ok"));
    }

    #[test]
    fn trim_summary_history_matches_iterative_oracle_and_encodes_linearly() {
        fn oracle(history: &mut Vec<HistoryEntry>, max_bytes: usize) -> usize {
            let first = usize::from(matches!(
                history.first(),
                Some(HistoryEntry::Compaction { .. })
            ));
            while history.len() > first + 1 && encoded_len(history) > max_bytes {
                history.remove(first);
            }
            first
        }
        let sizes = [1, 13, 4, 29, 0, 17, 7];
        for has_compaction in [false, true] {
            for count in 0..=7 {
                let mut base = Vec::new();
                if has_compaction {
                    base.push(HistoryEntry::Compaction {
                        summary: "earlier summary".into(),
                        kept: 2,
                    });
                }
                for i in 0..count {
                    base.push(HistoryEntry::Input(json!(
                        "a".repeat(sizes[i % sizes.len()])
                    )));
                }
                let total = encoded_len(&base);
                for max in 0..=total + 4 {
                    let mut actual: Vec<&HistoryEntry> = base.iter().collect();
                    let mut expected = base.clone();
                    let actual_first = trim_summary_history(&mut actual, max);
                    let expected_first = oracle(&mut expected, max);
                    assert_eq!(actual_first, expected_first);
                    assert_eq!(
                        actual.into_iter().cloned().collect::<Vec<_>>(),
                        expected,
                        "compaction={has_compaction} count={count} max={max}"
                    );
                }
            }
        }
        // Linear encoding count: 100 entries dropped down to the last fits in <= 101 encodings.
        let large_owned: Vec<_> = (0..100)
            .map(|i| HistoryEntry::Input(json!(format!("entry-{i:04}"))))
            .collect();
        let mut large: Vec<&HistoryEntry> = large_owned.iter().collect();
        let calls = crate::context::count_encodings(|| {
            trim_summary_history(&mut large, 30);
        });
        assert_eq!(large.len(), 1);
        assert!(calls <= 101, "expected linear encodings, got {calls}");
    }
}
