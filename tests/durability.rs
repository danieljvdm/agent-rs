#![cfg(feature = "sqlite")]
use agent_rs::{Host, HostOptions, sqlite::SqliteStore, *};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;

fn agent(responses: Vec<ModelResponse>, tools: Vec<Arc<dyn Tool>>) -> Agent {
    Agent::builder("test", Arc::new(ScriptedModel::new(responses)))
        .instructions("Be deterministic")
        .tools(tools)
        .build()
        .unwrap()
}
fn final_agent() -> Agent {
    agent(vec![ModelResponse::final_output(json!("done"))], vec![])
}
fn spec(name: &str, retry: RetryPolicy, requires_approval: bool) -> ToolSpec {
    ToolSpec::new(name, "1")
        .with_description(name)
        .with_retry(retry)
        .with_requires_approval(requires_approval)
}
async fn store(dir: &TempDir) -> Arc<SqliteStore> {
    Arc::new(
        SqliteStore::open(dir.path().join("state.sqlite"))
            .await
            .unwrap(),
    )
}
async fn wait_for(
    host: &Host<SqliteStore>,
    id: RunId,
    predicate: impl Fn(&RunState) -> bool,
) -> RunState {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = host.status(id).await.unwrap();
            if predicate(&state) {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("state did not reach expected condition")
}
fn options() -> HostOptions {
    HostOptions::default()
        .with_max_concurrent_runs(4)
        .with_poll_interval(Duration::from_millis(2))
}

#[tokio::test]
async fn acceptance_is_durable_idempotent_and_exclusive() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let agent = final_agent();
    let id = db
        .accept(
            &agent,
            "conversation",
            "request",
            json!({"question":1}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        db.accept(
            &agent,
            "conversation",
            "request",
            json!({"question":1}),
            None
        )
        .await
        .unwrap(),
        id
    );
    assert!(matches!(
        db.accept(
            &agent,
            "conversation",
            "request",
            json!({"question":2}),
            None
        )
        .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        db.accept(&agent, "conversation", "another", json!(1), None)
            .await,
        Err(Error::ConversationBusy)
    ));
    assert!(matches!(
        SqliteStore::open(dir.path().join("state.sqlite")).await,
        Err(Error::StoreBusy)
    ));
    db.close().await.unwrap();
    let db = store(&dir).await;
    assert_eq!(db.status(id).await.unwrap().input, json!({"question":1}));
    assert_eq!(db.due(now_ms(), 10).await.unwrap(), vec![id]);
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let completed = wait_for(&host, id, RunState::is_terminal).await;
    assert_eq!(
        completed.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    assert_eq!(db.history("conversation").await.unwrap().len(), 2);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn settled_run_state_history_and_operations_survive_reopening() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let tool = typed_tool::<Value, Value, _, _>(
        spec("echo", RetryPolicy::ReadOnly, false),
        |arguments, _| async move { Ok(ToolOutput::Complete(arguments)) },
    );
    let calls = |round: u32| {
        ModelResponse::tools(
            (0..2)
                .map(|index| ToolCall {
                    id: format!("{round}-{index}"),
                    name: "echo".into(),
                    arguments: json!({"round": round, "index": index}),
                })
                .collect(),
        )
    };
    let agent = agent(
        vec![
            calls(0),
            calls(1),
            ModelResponse::final_output(json!("done")),
        ],
        vec![tool],
    );
    let earlier = db
        .accept(&agent, "c", "earlier", json!(0), None)
        .await
        .unwrap();
    let mut state = db.claim(earlier).await.unwrap();
    agent
        .drive(&mut state, db.as_ref(), RunControl::default())
        .await
        .unwrap();
    let id = db
        .accept(&agent, "c", "measured", json!(1), None)
        .await
        .unwrap();
    let mut state = db.claim(id).await.unwrap();
    agent
        .drive(&mut state, db.as_ref(), RunControl::default())
        .await
        .unwrap();
    assert_eq!(
        state.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert_eq!(state.prior_context.len(), 4);
    let encoded = |state: &RunState| serde_json::to_value(state).unwrap();
    let status = db.status(id).await.unwrap();
    assert_eq!(encoded(&status), encoded(&state));
    let history = db.history("c").await.unwrap();
    assert_eq!(history.len(), 8);
    assert_eq!(&history[4..], state.history.as_slice());
    let operations = db.operations(id).await.unwrap();
    assert_eq!(
        operations
            .iter()
            .map(|op| op.call.id.as_str())
            .collect::<Vec<_>>(),
        ["0-0", "0-1", "1-0", "1-1"]
    );
    assert!(
        operations
            .iter()
            .all(|op| matches!(op.status, OperationStatus::Complete(_)))
    );
    db.close().await.unwrap();
    let db = store(&dir).await;
    assert_eq!(encoded(&db.status(id).await.unwrap()), encoded(&status));
    assert_eq!(db.history("c").await.unwrap(), history);
    assert_eq!(db.operations(id).await.unwrap(), operations);
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test]
async fn stale_generations_and_cancellation_cannot_overwrite_progress() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let agent = final_agent();
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut old = db.claim(id).await.unwrap();
    let mut current = db.claim(id).await.unwrap();
    old.phase = Phase::Settled(Settlement::Completed(json!("stale")));
    assert!(matches!(db.commit(&old).await, Err(Error::Stale)));
    assert_eq!(db.history("c").await.unwrap().len(), 1);
    db.request_cancel(id).await.unwrap();
    current.phase = Phase::Settled(Settlement::Completed(json!("also stale")));
    assert!(matches!(db.commit(&current).await, Err(Error::Stale)));
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    assert_eq!(
        wait_for(&host, id, RunState::is_terminal).await.phase,
        Phase::Settled(Settlement::Cancelled)
    );
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn ordinary_dispatched_effect_recovers_as_unknown_and_can_be_reconciled() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let tool =
        typed_tool::<Value, Value, _, _>(spec("mutate", RetryPolicy::Never, false), move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutput::Complete(json!("executed"))) }
        });
    let agent = agent(
        vec![
            ModelResponse::tools(vec![ToolCall {
                id: "op".into(),
                name: "mutate".into(),
                arguments: json!({}),
            }]),
            ModelResponse::final_output(json!("done")),
        ],
        vec![tool.clone()],
    );
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut interrupted = db.claim(id).await.unwrap();
    interrupted.phase = Phase::Tools;
    interrupted.usage.model_calls = 1;
    interrupted.usage.tool_calls = 1;
    interrupted.usage.active_ms = 30_000;
    let call = ToolCall {
        id: "op".into(),
        name: "mutate".into(),
        arguments: json!({}),
    };
    interrupted.pending_response = Some(ModelResponse::tools(vec![call.clone()]));
    interrupted.operations = vec![Operation::new(
        call,
        tool.spec().clone(),
        format!("{id}/op"),
        OperationStatus::Dispatched,
    )];
    let outcome = db.commit(&interrupted).await.unwrap();
    interrupted.apply_commit(outcome).unwrap();
    db.close().await.unwrap();
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let unknown = wait_for(&host, id, |s| {
        matches!(s.operations[0].status, OperationStatus::Unknown { .. })
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(unknown.usage.active_ms >= 30_000);
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    host.resolve(
        id,
        "op",
        Resolution::Reconcile(ToolResult {
            call_id: "op".into(),
            value: json!("confirmed"),
            is_error: false,
        }),
    )
    .await
    .unwrap();
    let done = wait_for(&host, id, RunState::is_terminal).await;
    assert_eq!(
        done.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(done.usage.tool_calls, 1);
    let history = db.history("c").await.unwrap();
    assert!(
        matches!(&history[1], HistoryEntry::Exchange { results, .. } if results[0].value == json!("confirmed"))
    );
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn approval_and_input_waits_survive_restart_and_duplicate_resolution_rejects() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let tool =
        typed_tool::<Value, Value, _, _>(spec("ask", RetryPolicy::ReadOnly, true), move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(ToolOutput::Wait(WaitRequest::Input {
                    prompt: "Which option?".into(),
                }))
            }
        });
    let agent = agent(
        vec![
            ModelResponse::tools(vec![ToolCall {
                id: "ask-1".into(),
                name: "ask".into(),
                arguments: json!({}),
            }]),
            ModelResponse::final_output(json!("done")),
        ],
        vec![tool],
    );
    let mut host = Host::start(db.clone(), agent.clone(), options()).unwrap();
    let id = host.submit("c", "k", json!(1), None).await.unwrap();
    wait_for(&host, id, |s| {
        s.operations
            .first()
            .is_some_and(|o| matches!(o.status, OperationStatus::Approval))
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent.clone(), options()).unwrap();
    host.resolve(id, "ask-1", Resolution::Approve(true))
        .await
        .unwrap();
    wait_for(&host, id, |s| {
        s.operations.first().is_some_and(|o| {
            matches!(
                o.status,
                OperationStatus::Waiting(WaitRequest::Input { .. })
            )
        })
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let before = host.status(id).await.unwrap().usage;
    host.resolve(id, "ask-1", Resolution::Input(json!("A")))
        .await
        .unwrap();
    assert!(matches!(
        host.resolve(id, "ask-1", Resolution::Input(json!("B")))
            .await,
        Err(Error::NotWaiting)
    ));
    let done = wait_for(&host, id, RunState::is_terminal).await;
    assert_eq!(
        done.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(done.usage.tool_calls, before.tool_calls);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn due_time_wait_recovers_without_a_notification() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let tool = typed_tool::<Value, Value, _, _>(
        spec("later", RetryPolicy::ReadOnly, false),
        |_, _| async {
            Ok(ToolOutput::Wait(WaitRequest::Until {
                unix_ms: now_ms() + 150,
            }))
        },
    );
    let agent = agent(
        vec![
            ModelResponse::tools(vec![ToolCall {
                id: "timer".into(),
                name: "later".into(),
                arguments: json!({}),
            }]),
            ModelResponse::final_output(json!("done")),
        ],
        vec![tool],
    );
    let mut host = Host::start(db.clone(), agent.clone(), options()).unwrap();
    let id = host.submit("c", "k", json!(1), None).await.unwrap();
    let waiting = wait_for(&host, id, |s| {
        s.operations.first().is_some_and(|o| {
            matches!(
                o.status,
                OperationStatus::Waiting(WaitRequest::Until { .. })
            )
        })
    })
    .await;
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(175)).await;
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let done = wait_for(&host, id, RunState::is_terminal).await;
    assert_eq!(
        done.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert_eq!(done.usage.tool_calls, waiting.usage.tool_calls);
    assert!(done.usage.active_ms < waiting.usage.active_ms + 100);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_keeps_accepted_work_and_single_host_ownership() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let agent = final_agent();
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut host = Host::start(db.clone(), agent.clone(), options()).unwrap();
    assert!(matches!(
        Host::start(db.clone(), agent.clone(), options()),
        Err(Error::StoreBusy)
    ));
    host.shutdown().await.unwrap();
    assert!(!db.status(id).await.unwrap().cancel_requested);
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    assert_eq!(
        wait_for(&host, id, RunState::is_terminal).await.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn terminal_uncertainty_remains_resolvable() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let agent = final_agent();
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut state = db.claim(id).await.unwrap();
    state.phase = Phase::Settled(Settlement::Cancelled);
    state.cancel_requested = true;
    state.operations.push(Operation::new(
        ToolCall {
            id: "effect".into(),
            name: "mutate".into(),
            arguments: json!({}),
        },
        spec("mutate", RetryPolicy::Never, false),
        "stable",
        OperationStatus::Unknown {
            reason: "cancelled in flight".into(),
        },
    ));
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    db.resolve(
        id,
        "effect",
        Resolution::Reconcile(ToolResult {
            call_id: "effect".into(),
            value: json!("booked"),
            is_error: false,
        }),
    )
    .await
    .unwrap();
    let retained = db.status(id).await.unwrap();
    assert_eq!(retained.phase, Phase::Settled(Settlement::Cancelled));
    assert!(
        matches!(&retained.operations[0].status, OperationStatus::Complete(result) if result.value == json!("booked"))
    );
    assert!(matches!(
        &db.operations(id).await.unwrap()[0].status,
        OperationStatus::Complete(_)
    ));
    db.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_owner_is_exclusive_and_hardlinked_databases_are_rejected() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    std::os::unix::fs::symlink(
        dir.path().join("state.sqlite"),
        dir.path().join("alias.sqlite"),
    )
    .unwrap();
    assert!(matches!(
        SqliteStore::open(dir.path().join("alias.sqlite")).await,
        Err(Error::StoreBusy)
    ));
    db.close().await.unwrap();
    std::fs::hard_link(
        dir.path().join("state.sqlite"),
        dir.path().join("hard.sqlite"),
    )
    .unwrap();
    assert!(matches!(
        SqliteStore::open(dir.path().join("hard.sqlite")).await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn safe_retry_reuses_key_and_completed_batch_members_are_not_repeated() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_handler = seen.clone();
    let tool = typed_tool::<Value, Value, _, _>(
        spec(
            "safe",
            RetryPolicy::Idempotent {
                contract: "provider-key-v1".into(),
            },
            false,
        ),
        move |arguments, context| {
            seen_handler
                .lock()
                .unwrap()
                .push((arguments.clone(), context.idempotency_key));
            async move { Ok(ToolOutput::Complete(arguments)) }
        },
    );
    let first = ToolCall {
        id: "already".into(),
        name: "safe".into(),
        arguments: json!(1),
    };
    let second = ToolCall {
        id: "retry".into(),
        name: "safe".into(),
        arguments: json!(2),
    };
    let response = ModelResponse::tools(vec![first.clone(), second.clone()]);
    let agent = agent(
        vec![response.clone(), ModelResponse::final_output(json!("done"))],
        vec![tool.clone()],
    );
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut state = db.claim(id).await.unwrap();
    state.phase = Phase::Tools;
    state.pending_response = Some(response);
    state.usage.model_calls = 1;
    state.usage.tool_calls = 2;
    state.usage.active_ms = 30_000;
    state.operations = vec![
        Operation::new(
            first,
            tool.spec().clone(),
            "key-a",
            OperationStatus::Complete(ToolResult {
                call_id: "already".into(),
                value: json!(1),
                is_error: false,
            }),
        ),
        Operation::new(
            second,
            tool.spec().clone(),
            "key-b",
            OperationStatus::Dispatched,
        ),
    ];
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    db.close().await.unwrap();
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let done = wait_for(&host, id, RunState::is_terminal).await;
    assert_eq!(
        done.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    assert_eq!(*seen.lock().unwrap(), vec![(json!(2), "key-b".into())]);
    assert_eq!(done.usage.tool_calls, 3);
    assert!(done.usage.active_ms >= 30_000);
    assert!(
        matches!(&db.history("c").await.unwrap()[1], HistoryEntry::Exchange { results, .. } if results.iter().map(|r|r.call_id.as_str()).collect::<Vec<_>>() == vec!["already", "retry"])
    );
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn incompatible_binding_is_visible_and_stays_blocked_until_repaired() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let original = final_agent();
    let id = db
        .accept(&original, "c", "k", json!(1), None)
        .await
        .unwrap();
    let changed = Agent::builder(
        "test",
        Arc::new(ScriptedModel::new(vec![ModelResponse::final_output(
            json!("changed"),
        )])),
    )
    .instructions("Changed instructions")
    .build()
    .unwrap();
    let mut host = Host::start(db.clone(), changed, options()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if db.last_error(id).await.unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        db.last_error(id)
            .await
            .unwrap()
            .unwrap()
            .contains("incompatible")
    );
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    assert!(!db.status(id).await.unwrap().is_terminal());
    host.shutdown().await.unwrap();
    let mut host = Host::start(db.clone(), original, options()).unwrap();
    host.retry(id).await.unwrap();
    assert_eq!(
        wait_for(&host, id, RunState::is_terminal).await.phase,
        Phase::Settled(Settlement::Completed(json!("done")))
    );
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn waiting_sibling_does_not_hide_an_abandoned_dispatched_effect() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let tool =
        typed_tool::<Value, Value, _, _>(spec("mutate", RetryPolicy::Never, false), move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutput::Complete(json!("executed"))) }
        });
    let agent = agent(
        vec![ModelResponse::final_output(json!("unused"))],
        vec![tool.clone()],
    );
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut state = db.claim(id).await.unwrap();
    let calls = ["waiting", "dispatched"].map(|id| ToolCall {
        id: id.into(),
        name: "mutate".into(),
        arguments: json!({}),
    });
    state.phase = Phase::Tools;
    state.pending_response = Some(ModelResponse::tools(calls.to_vec()));
    state.usage.model_calls = 1;
    state.usage.tool_calls = 2;
    state.operations = vec![
        Operation::new(
            calls[0].clone(),
            tool.spec().clone(),
            "a",
            OperationStatus::Waiting(WaitRequest::Input {
                prompt: "continue?".into(),
            }),
        ),
        Operation::new(
            calls[1].clone(),
            tool.spec().clone(),
            "b",
            OperationStatus::Dispatched,
        ),
    ];
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    db.close().await.unwrap();
    let db = store(&dir).await;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let recovered = wait_for(&host, id, |s| {
        matches!(s.operations[1].status, OperationStatus::Unknown { .. })
    })
    .await;
    assert!(matches!(
        recovered.operations[0].status,
        OperationStatus::Waiting(_)
    ));
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn late_error_cannot_suppress_cancel_resolution_or_repair() {
    use agent_rs::CheckpointPosition;
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let agent = final_agent();
    let cancelled = db
        .accept(&agent, "cancel", "k", json!(1), None)
        .await
        .unwrap();
    let state = db.claim(cancelled).await.unwrap();
    let old = CheckpointPosition::from(&state);
    db.request_cancel(cancelled).await.unwrap();
    assert!(
        !db.record_error(cancelled, old, "late".into())
            .await
            .unwrap()
    );
    assert!(db.due(now_ms(), 10).await.unwrap().contains(&cancelled));

    let resolved = db
        .accept(&agent, "resolve", "k", json!(1), None)
        .await
        .unwrap();
    let mut state = db.claim(resolved).await.unwrap();
    state.phase = Phase::Tools;
    state.operations.push(Operation::new(
        ToolCall {
            id: "wait".into(),
            name: "ask".into(),
            arguments: json!({}),
        },
        spec("ask", RetryPolicy::ReadOnly, false),
        "wait",
        OperationStatus::Waiting(WaitRequest::Input { prompt: "?".into() }),
    ));
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    let old = CheckpointPosition::from(&state);
    db.resolve(resolved, "wait", Resolution::Input(json!("reply")))
        .await
        .unwrap();
    assert!(!db.record_error(resolved, old, "late".into()).await.unwrap());
    assert!(db.due(now_ms(), 10).await.unwrap().contains(&resolved));

    let repaired = db
        .accept(&agent, "repair", "k", json!(1), None)
        .await
        .unwrap();
    let state = db.claim(repaired).await.unwrap();
    let old = CheckpointPosition::from(&state);
    assert!(
        db.record_error(repaired, old, "temporarily unavailable".into())
            .await
            .unwrap()
    );
    assert!(!db.due(now_ms(), 10).await.unwrap().contains(&repaired));
    db.retry(repaired).await.unwrap();
    assert!(!db.record_error(repaired, old, "late".into()).await.unwrap());
    assert!(db.due(now_ms(), 10).await.unwrap().contains(&repaired));
    assert_eq!(db.last_error(repaired).await.unwrap(), None);
    db.close().await.unwrap();
}

#[tokio::test]
async fn safe_dispatched_sibling_with_wait_is_recovered_once_without_busy_loop() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let tool = typed_tool::<Value, Value, _, _>(
        spec("safe", RetryPolicy::ReadOnly, false),
        move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutput::Complete(json!("unused"))) }
        },
    );
    let agent = agent(vec![], vec![tool.clone()]);
    let id = db.accept(&agent, "c", "k", json!(1), None).await.unwrap();
    let mut state = db.claim(id).await.unwrap();
    state.phase = Phase::Tools;
    state.operations = ["wait", "effect"]
        .iter()
        .map(|id| {
            Operation::new(
                ToolCall {
                    id: (*id).into(),
                    name: "safe".into(),
                    arguments: json!({}),
                },
                tool.spec().clone(),
                *id,
                if *id == "wait" {
                    OperationStatus::Waiting(WaitRequest::Input { prompt: "?".into() })
                } else {
                    OperationStatus::Dispatched
                },
            )
        })
        .collect();
    state.pending_response = Some(ModelResponse::tools(
        state.operations.iter().map(|o| o.call.clone()).collect(),
    ));
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    let generation = state.generation;
    let mut host = Host::start(db.clone(), agent, options()).unwrap();
    let recovered = wait_for(&host, id, |s| s.generation > generation).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let stable = db.status(id).await.unwrap();
    assert_eq!(stable.generation, recovered.generation);
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn repaired_binding_retries_abandoned_dispatch_behind_an_input_wait() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let tool =
        typed_tool::<Value, Value, _, _>(spec("mutate", RetryPolicy::Never, false), |_, _| async {
            Ok(ToolOutput::Complete(json!("must not run")))
        });
    let original = agent(vec![], vec![tool.clone()]);
    let id = db
        .accept(&original, "c", "k", json!(1), None)
        .await
        .unwrap();
    let mut state = db.claim(id).await.unwrap();
    state.phase = Phase::Tools;
    state.operations = ["wait", "effect"]
        .iter()
        .map(|id| {
            Operation::new(
                ToolCall {
                    id: (*id).into(),
                    name: "mutate".into(),
                    arguments: json!({}),
                },
                tool.spec().clone(),
                *id,
                if *id == "wait" {
                    OperationStatus::Waiting(WaitRequest::Input { prompt: "?".into() })
                } else {
                    OperationStatus::Dispatched
                },
            )
        })
        .collect();
    state.pending_response = Some(ModelResponse::tools(
        state.operations.iter().map(|o| o.call.clone()).collect(),
    ));
    let outcome = db.commit(&state).await.unwrap();
    state.apply_commit(outcome).unwrap();
    let changed = Agent::builder("test", Arc::new(ScriptedModel::new(vec![])))
        .instructions("Changed instructions")
        .tool(tool)
        .build()
        .unwrap();
    let mut host = Host::start(db.clone(), changed, options()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while db.last_error(id).await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    host.shutdown().await.unwrap();
    let mut host = Host::start(db.clone(), original, options()).unwrap();
    // Let the initial pass exclude the run with a retained binding error.
    tokio::time::sleep(Duration::from_millis(10)).await;
    host.retry(id).await.unwrap();
    let recovered = wait_for(&host, id, |s| {
        matches!(s.operations[1].status, OperationStatus::Unknown { .. })
    })
    .await;
    assert!(matches!(
        recovered.operations[0].status,
        OperationStatus::Waiting(_)
    ));
    assert!(db.due(now_ms(), 10).await.unwrap().is_empty());
    assert_eq!(db.last_error(id).await.unwrap(), None);
    host.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn repeated_host_shutdown_joins_cleanup_before_releasing_lease() {
    use async_trait::async_trait;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    struct SlowCleanup {
        spec: ToolSpec,
        started: Notify,
        cleaned: AtomicBool,
    }
    #[async_trait]
    impl Tool for SlowCleanup {
        fn spec(&self) -> &ToolSpec {
            &self.spec
        }
        fn validate(&self, _: &Value) -> Result<()> {
            Ok(())
        }
        async fn execute(&self, _: Value, _: ToolContext) -> Result<ToolOutput<Value>> {
            self.started.notify_one();
            std::future::pending().await
        }
        async fn cleanup(&self, _: ToolContext) -> Result<()> {
            tokio::time::sleep(Duration::from_millis(80)).await;
            self.cleaned.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let tool = Arc::new(SlowCleanup {
        spec: spec("slow", RetryPolicy::Never, false),
        started: Notify::new(),
        cleaned: AtomicBool::new(false),
    });
    let agent = agent(
        vec![ModelResponse::tools(vec![ToolCall {
            id: "op".into(),
            name: "slow".into(),
            arguments: json!({}),
        }])],
        vec![tool.clone()],
    );
    let mut host = Host::start(db.clone(), agent.clone(), options()).unwrap();
    host.submit("c", "k", json!(1), None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool.started.notified())
        .await
        .unwrap();
    // Cancelling the first shutdown wait leaves the scheduler running and the lease held.
    assert!(
        tokio::time::timeout(Duration::from_millis(15), host.shutdown())
            .await
            .is_err()
    );
    assert!(!tool.cleaned.load(Ordering::SeqCst));
    assert!(matches!(
        Host::start(db.clone(), agent.clone(), options()),
        Err(Error::StoreBusy)
    ));
    // Calling shutdown again awaits the same scheduler task to completion.
    host.shutdown().await.unwrap();
    assert!(tool.cleaned.load(Ordering::SeqCst));
    host.shutdown().await.unwrap();
    let mut reopened = Host::start(db.clone(), agent, options()).unwrap();
    reopened.shutdown().await.unwrap();
    db.close().await.unwrap();
}

#[test]
fn scheduler_panic_invalidates_health_and_admission() {
    // A Tokio runtime without the time driver causes the host's poll sleep to panic.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = Arc::new(MemoryStore::default());
        let mut host = Host::start(store, final_agent(), options()).unwrap();
        for _ in 0..32 {
            if host.health().is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(matches!(host.health(), Err(Error::Storage(_))));
        assert!(matches!(
            host.submit("c", "k", json!(1), None).await,
            Err(Error::Storage(_))
        ));
        assert!(matches!(host.shutdown().await, Err(Error::Storage(_))));
        assert!(matches!(host.shutdown().await, Err(Error::Storage(_))));
    });
}

#[tokio::test]
async fn host_drain_preserves_record_error_failure() {
    use async_trait::async_trait;

    struct FailClaimAndRecord(MemoryStore);
    #[async_trait]
    impl Checkpoint for FailClaimAndRecord {
        async fn commit(&self, state: &RunState) -> Result<CommitOutcome> {
            self.0.commit(state).await
        }
    }
    #[async_trait]
    impl DurableStore for FailClaimAndRecord {
        fn lease(&self) -> Result<StoreLease> {
            self.0.lease()
        }
        async fn accept(
            &self,
            agent: &Agent,
            conversation_id: &str,
            idempotency_key: &str,
            input: Value,
            expires_at_ms: Option<u64>,
        ) -> Result<RunId> {
            self.0
                .accept(
                    agent,
                    conversation_id,
                    idempotency_key,
                    input,
                    expires_at_ms,
                )
                .await
        }
        async fn claim(&self, _: RunId) -> Result<RunState> {
            Err(Error::storage("injected claim failure"))
        }
        async fn status(&self, id: RunId) -> Result<RunState> {
            self.0.status(id).await
        }
        async fn position(&self, id: RunId) -> Result<CheckpointPosition> {
            self.0.position(id).await
        }
        async fn operations(&self, id: RunId) -> Result<Vec<Operation>> {
            self.0.operations(id).await
        }
        async fn history(&self, conversation_id: &str) -> Result<Vec<HistoryEntry>> {
            self.0.history(conversation_id).await
        }
        async fn due(&self, now_ms: u64, limit: usize) -> Result<Vec<RunId>> {
            self.0.due(now_ms, limit).await
        }
        async fn recovery_page(&self, after: Option<RunId>, limit: usize) -> Result<Vec<RunId>> {
            self.0.recovery_page(after, limit).await
        }
        async fn request_cancel(&self, id: RunId) -> Result<()> {
            self.0.request_cancel(id).await
        }
        async fn resolve(&self, id: RunId, call_id: &str, resolution: Resolution) -> Result<()> {
            self.0.resolve(id, call_id, resolution).await
        }
        async fn update(&self, id: RunId, update: RunUpdate) -> Result<()> {
            self.0.update(id, update).await
        }
        async fn retry(&self, id: RunId) -> Result<()> {
            self.0.retry(id).await
        }
        async fn record_error(&self, _: RunId, _: CheckpointPosition, _: String) -> Result<bool> {
            Err(Error::storage("injected record_error failure"))
        }
        async fn last_error(&self, id: RunId) -> Result<Option<String>> {
            self.0.last_error(id).await
        }
    }

    let store = Arc::new(FailClaimAndRecord(MemoryStore::default()));
    let agent = final_agent();
    store
        .accept(&agent, "c", "k", json!(1), None)
        .await
        .unwrap();
    let mut host = Host::start(store, agent, options()).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Err(error) = host.health() {
                break error;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(error.to_string().contains("record_error"), "{error}");
    let shutdown = host.shutdown().await.unwrap_err();
    assert!(shutdown.to_string().contains("record_error"), "{shutdown}");
}

#[tokio::test]
async fn sqlite_close_is_cancel_safe_and_independent_of_parked_callers() {
    let dir = TempDir::new().unwrap();
    let db = store(&dir).await;
    let id = db
        .accept(&final_agent(), "c", "k", json!(1), None)
        .await
        .unwrap();
    // Create a parked caller whose future holds an Arc to the store without being polled to
    // completion, then cancel a first close() and run two concurrent close() calls.
    let parked = db.status(id);
    let _ = tokio::time::timeout(Duration::ZERO, db.close()).await;
    let (first, second) = tokio::join!(db.close(), db.close());
    first.unwrap();
    second.unwrap();
    assert!(matches!(parked.await, Err(Error::Storage(_))));
    assert!(matches!(db.status(id).await, Err(Error::Storage(_))));
    // The database file can now be reopened cleanly.
    let reopened = store(&dir).await;
    assert_eq!(reopened.status(id).await.unwrap().input, json!(1));
    reopened.close().await.unwrap();
}

/// The current UTC Unix time in milliseconds, the unit of run expiry and timer waits.
fn now_ms() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    u64::try_from(now.expect("clock after 1970").as_millis()).expect("milliseconds fit u64")
}
