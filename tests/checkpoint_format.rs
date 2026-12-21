//! The SQLite checkpoint format rejects what it did not write: corrupt or foreign data is a
//! storage error, and a newer schema or state version is `Error::Incompatible`.
#![cfg(feature = "sqlite")]

use agent_rs::{sqlite::SqliteStore, *};
use rusqlite::{Connection, params};
use serde_json::json;
use std::{path::PathBuf, sync::Arc};
use tempfile::TempDir;

struct Fixture {
    _directory: TempDir,
    path: PathBuf,
    expected: RunState,
}
impl Fixture {
    /// One accepted run with an input that exercises JSON number and string fidelity.
    async fn new() -> Self {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("checkpoint.sqlite");
        let store = SqliteStore::open(&path).await.unwrap();
        let agent = Agent::builder("format-test", Arc::new(ScriptedModel::new(vec![])))
            .instructions("Do not call the model")
            .build()
            .unwrap();
        let input = json!({
            "nested": [null, true, "quotes: \" and Unicode: λ", -0.0, 1.25, 9007199254740993u64],
            "object": {"answer": 42}
        });
        let id = store
            .accept(&agent, "conversation", "request", input.clone(), Some(1234))
            .await
            .unwrap();
        let expected = store.claim(id).await.unwrap();
        assert_eq!(expected.input, input);
        store.close().await.unwrap();
        Self {
            _directory: directory,
            path,
            expected,
        }
    }
    /// Apply `sql` to the closed database, then reopen it and load the run.
    async fn status_after(&self, sql: &str) -> Result<RunState> {
        Connection::open(&self.path)
            .unwrap()
            .execute(sql, params![self.expected.id.to_string()])
            .unwrap();
        let store = SqliteStore::open(&self.path).await?;
        let result = store.status(self.expected.id).await;
        store.close().await.unwrap();
        result
    }
}

#[tokio::test]
async fn reopened_runs_preserve_every_field_exactly() {
    let fixture = Fixture::new().await;
    let state = fixture
        .status_after("UPDATE runs SET id=id WHERE id=?1")
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_string(&state).unwrap(),
        serde_json::to_string(&fixture.expected).unwrap()
    );
    let zero = state.input["nested"][3].as_f64().unwrap();
    assert_eq!(zero.to_bits(), (-0.0f64).to_bits());
    assert_eq!(state.input["nested"][5].as_u64(), Some(9007199254740993));
}

/// What a run writes is pinned byte for byte, so a feature it does not use cannot grow it.
#[tokio::test]
async fn a_plain_run_keeps_its_stored_encoding() {
    let fixture = Fixture::new().await;
    let progress: String = Connection::open(&fixture.path)
        .unwrap()
        .query_row(
            "SELECT progress FROM checkpoints WHERE run_id=?1",
            [fixture.expected.id.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        progress,
        r#"{"cancel_requested":false,"phase":"Ready","usage":{"model_calls":0,"tool_calls":0,"input_tokens":0,"output_tokens":0,"active_ms":0},"pending_response":null,"operations":[]}"#
    );
    let encoded = serde_json::to_value(&fixture.expected).unwrap();
    let mut fields: Vec<&str> = encoded
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "agent_id",
            "binding",
            "cancel_requested",
            "conversation_id",
            "expires_at_ms",
            "generation",
            "history",
            "id",
            "input",
            "limits",
            "operations",
            "pending_response",
            "phase",
            "prior_context",
            "revision",
            "usage",
            "version",
        ]
    );
}

#[tokio::test]
async fn other_schema_versions_and_newer_state_versions_are_incompatible() {
    for version in [1, 3] {
        let fixture = Fixture::new().await;
        Connection::open(&fixture.path)
            .unwrap()
            .pragma_update(None, "user_version", version)
            .unwrap();
        let result = SqliteStore::open(&fixture.path).await;
        assert!(
            matches!(result, Err(Error::Incompatible(_))),
            "schema {version}: {:?}",
            result.err()
        );
    }
    let fixture = Fixture::new().await;
    let result = fixture
        .status_after("UPDATE runs SET version=version+1 WHERE id=?1")
        .await;
    assert!(matches!(result, Err(Error::Incompatible(_))), "{result:?}");
    let store = SqliteStore::open(&fixture.path).await.unwrap();
    assert!(matches!(
        store.claim(fixture.expected.id).await,
        Err(Error::Incompatible(_))
    ));
    store.close().await.unwrap();
}

#[tokio::test]
async fn corrupt_or_foreign_data_is_a_storage_error() {
    let fixture = Fixture::new().await;
    // The whole state where only progress belongs: an encoding this format never writes.
    let foreign = serde_json::to_string(&fixture.expected).unwrap();
    let cases = [
        ("malformed progress", "UPDATE checkpoints SET progress='{' WHERE run_id=?1".to_owned()),
        (
            "trailing content",
            "UPDATE checkpoints SET progress=progress||' trailing' WHERE run_id=?1".to_owned(),
        ),
        (
            "progress missing fields",
            "UPDATE checkpoints SET progress='{}' WHERE run_id=?1".to_owned(),
        ),
        (
            "foreign progress",
            format!(
                "UPDATE checkpoints SET progress='{}' WHERE run_id=?1",
                foreign.replace('\'', "''")
            ),
        ),
        (
            "invalid known field",
            "UPDATE checkpoints SET progress=json_set(progress,'$.cancel_requested','yes') WHERE run_id=?1"
                .to_owned(),
        ),
        (
            "malformed binding",
            "UPDATE runs SET binding='not json' WHERE id=?1".to_owned(),
        ),
        (
            "foreign prior context",
            "UPDATE runs SET prior_context='{\"entries\":[]}' WHERE id=?1".to_owned(),
        ),
        (
            "malformed history entry",
            "UPDATE history SET entry='[' WHERE run_id=?1".to_owned(),
        ),
        (
            "missing history",
            "DELETE FROM history WHERE run_id=?1".to_owned(),
        ),
        (
            "negative counter",
            "UPDATE checkpoints SET revision=-1 WHERE run_id=?1".to_owned(),
        ),
    ];
    for (case, sql) in cases {
        let fixture = Fixture::new().await;
        let result = fixture.status_after(&sql).await;
        assert!(
            matches!(result, Err(Error::Storage(_))),
            "{case}: {result:?}"
        );
        // Undecodable data keeps the decoder's error as the cause.
        if case == "malformed progress" {
            let error = result.unwrap_err();
            let cause = std::error::Error::source(&error).unwrap();
            assert!(cause.is::<serde_json::Error>(), "{case}: {cause:?}");
        }
    }
}

#[test]
fn legacy_null_tool_turn_decodes_with_none_output() {
    // A persisted tool turn with `"output": null` still decodes with `output: None`.
    let tool_turn: ModelResponse = serde_json::from_str(
        r#"{"output":null,"tools":[{"id":"c1","name":"t","arguments":{}}],"usage":{"input":1,"output":2}}"#,
    )
    .unwrap();
    assert_eq!(tool_turn.output, None);
    assert_eq!(tool_turn.tools.len(), 1);
}

#[tokio::test]
async fn opening_foreign_or_unsupported_sqlite_file_leaves_it_untouched() {
    let dir = TempDir::new().unwrap();
    let foreign_path = dir.path().join("foreign.sqlite");
    {
        let conn = Connection::open(&foreign_path).unwrap();
        conn.execute_batch("CREATE TABLE notes(body TEXT);")
            .unwrap();
    }
    assert!(matches!(
        SqliteStore::open(&foreign_path).await,
        Err(Error::Incompatible(_))
    ));
    let conn = Connection::open(&foreign_path).unwrap();
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    let has_runs: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='runs')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((version, mode.as_str(), has_runs), (0, "delete", false));

    // Unsupported schema version must also leave journal mode untouched.
    let future_path = dir.path().join("future.sqlite");
    {
        let conn = Connection::open(&future_path).unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
    }
    assert!(matches!(
        SqliteStore::open(&future_path).await,
        Err(Error::Incompatible(_))
    ));
    let conn = Connection::open(&future_path).unwrap();
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");

    // Version-0 DB holding only a view or a table named `sqlitex` (LIKE wildcard edge case)
    // must be rejected read-only without changing journal mode or user_version.
    for (name, ddl) in [
        ("view_only.sqlite", "CREATE VIEW v AS SELECT 1;"),
        ("sqlitex.sqlite", "CREATE TABLE sqlitex(id INTEGER);"),
    ] {
        let path = dir.path().join(name);
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(ddl).unwrap();
        }
        assert!(
            matches!(SqliteStore::open(&path).await, Err(Error::Incompatible(_))),
            "{name}"
        );
        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!((version, mode.as_str()), (0, "delete"), "{name}");
    }

    // Version-2 lookalike with incompatible columns on core or optional tables must be
    // rejected read-only before WAL or DDL.
    let bad_core = dir.path().join("v2_lookalike_core.sqlite");
    {
        let conn = Connection::open(&bad_core).unwrap();
        conn.execute_batch(
            "CREATE TABLE runs(x TEXT);
             CREATE TABLE checkpoints(x TEXT);
             CREATE TABLE history(x TEXT);
             CREATE TABLE operations(x TEXT);
             PRAGMA user_version=2;",
        )
        .unwrap();
    }
    assert!(matches!(
        SqliteStore::open(&bad_core).await,
        Err(Error::Incompatible(_))
    ));
    let conn = Connection::open(&bad_core).unwrap();
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    let has_steering: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='steering')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((mode.as_str(), has_steering), ("delete", false));

    // Version-2 DB with valid core tables plus an incompatible optional table is rejected
    // read-only before WAL.
    let bad_optional = dir.path().join("v2_lookalike_optional.sqlite");
    {
        let store = SqliteStore::open(&bad_optional).await.unwrap();
        store.close().await.unwrap();
        let conn = Connection::open(&bad_optional).unwrap();
        conn.pragma_update(None, "journal_mode", "delete").unwrap();
        conn.execute_batch("DROP TABLE steering; CREATE TABLE steering(wrong TEXT);")
            .unwrap();
    }
    assert!(matches!(
        SqliteStore::open(&bad_optional).await,
        Err(Error::Incompatible(_))
    ));
    let conn = Connection::open(&bad_optional).unwrap();
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[test]
fn legacy_uuid_json_round_trips_transparently_with_newtype_ids() {
    let raw = "01234567-89ab-cdef-0123-456789abcdef";
    let run_id: RunId = serde_json::from_str(&format!("\"{raw}\"")).unwrap();
    let steering_id: SteeringId = serde_json::from_str(&format!("\"{raw}\"")).unwrap();
    assert_eq!(
        serde_json::to_string(&run_id).unwrap(),
        format!("\"{raw}\"")
    );
    assert_eq!(
        serde_json::to_string(&steering_id).unwrap(),
        format!("\"{raw}\"")
    );
    let entry: HistoryEntry = serde_json::from_str(&format!(
        r#"{{"Steering":{{"id":"{raw}","instruction":"stay on topic"}}}}"#
    ))
    .unwrap();
    assert_eq!(
        entry,
        HistoryEntry::Steering {
            id: steering_id,
            instruction: "stay on topic".into(),
        }
    );
}

#[tokio::test]
async fn legacy_pre_upgrade_deep_history_and_pending_operations_remain_usable() {
    fn nest(depth: usize) -> serde_json::Value {
        let mut value = json!(0);
        for _ in 0..depth {
            value = json!([value]);
        }
        value
    }
    fn insert_legacy_settled(
        conn: &Connection,
        agent: &Agent,
        conversation: &str,
        id: RunId,
        input: &serde_json::Value,
    ) {
        let binding = serde_json::to_string(agent.binding()).unwrap();
        let limits = serde_json::to_string(agent.limits()).unwrap();
        let progress = serde_json::to_string(&json!({
            "cancel_requested": false,
            "phase": {"Settled": {"Completed": "old-done"}},
            "usage": {"model_calls": 1, "tool_calls": 0, "input_tokens": 0, "output_tokens": 0, "active_ms": 1},
            "pending_response": null,
            "operations": [],
        }))
        .unwrap();
        conn.execute(
            "INSERT INTO runs(id,conversation,idempotency_key,version,agent_id,binding,input,limits,expires_at,prior_context)
             VALUES(?1,?2,'old-key',1,'legacy-agent',?3,?4,?5,NULL,'[]')",
            rusqlite::params![
                id.to_string(),
                conversation,
                binding,
                serde_json::to_string(input).unwrap(),
                limits
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO checkpoints(run_id,conversation,generation,revision,history_len,progress,settled,wake_at,recover)
             VALUES(?1,?2,1,1,1,?3,1,NULL,0)",
            rusqlite::params![id.to_string(), conversation, progress],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO history(run_id,conversation,ordinal,entry) VALUES(?1,?2,0,?3)",
            rusqlite::params![
                id.to_string(),
                conversation,
                serde_json::to_string(&HistoryEntry::Input(input.clone())).unwrap()
            ],
        )
        .unwrap();
    }
    fn insert_legacy_pending(
        conn: &Connection,
        agent: &Agent,
        tool: &Arc<dyn Tool>,
        conversation: &str,
        id: RunId,
        call_id: &str,
        args: &serde_json::Value,
    ) {
        let binding = serde_json::to_string(agent.binding()).unwrap();
        let limits = serde_json::to_string(agent.limits()).unwrap();
        let call = ToolCall {
            id: call_id.into(),
            name: "ask".into(),
            arguments: args.clone(),
        };
        let op = Operation::new(
            call.clone(),
            tool.spec().clone(),
            format!("{id}/{call_id}"),
            OperationStatus::Waiting(WaitRequest::Input {
                prompt: "continue?".into(),
            }),
        );
        let progress = serde_json::to_string(&json!({
            "cancel_requested": false,
            "phase": "Tools",
            "usage": {"model_calls": 1, "tool_calls": 1, "input_tokens": 0, "output_tokens": 0, "active_ms": 1},
            "pending_response": ModelResponse::tools(vec![call]),
            "operations": [&op],
        }))
        .unwrap();
        conn.execute(
            "INSERT INTO runs(id,conversation,idempotency_key,version,agent_id,binding,input,limits,expires_at,prior_context)
             VALUES(?1,?2,'pending-key',1,'legacy-agent',?3,'\"start\"',?4,NULL,'[]')",
            rusqlite::params![id.to_string(), conversation, binding, limits],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO checkpoints(run_id,conversation,generation,revision,history_len,progress,settled,wake_at,recover)
             VALUES(?1,?2,1,1,1,?3,0,NULL,0)",
            rusqlite::params![id.to_string(), conversation, progress],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO history(run_id,conversation,ordinal,entry) VALUES(?1,?2,0,?3)",
            rusqlite::params![
                id.to_string(),
                conversation,
                serde_json::to_string(&HistoryEntry::Input(json!("start"))).unwrap()
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO operations(run_id,call_id,operation) VALUES(?1,?2,?3)",
            rusqlite::params![id.to_string(), call_id, serde_json::to_string(&op).unwrap()],
        )
        .unwrap();
    }

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("legacy-deep.sqlite");
    let tool = typed_tool::<serde_json::Value, serde_json::Value, _, _>(
        ToolSpec::new("ask", "1").with_retry(RetryPolicy::ReadOnly),
        |_, _| async {
            Ok(ToolOutput::Wait(WaitRequest::Input {
                prompt: "continue?".into(),
            }))
        },
    );
    let agent = Agent::builder(
        "legacy-agent",
        Arc::new(ScriptedModel::new(vec![
            ModelResponse::final_output(json!("followed-up")),
            ModelResponse::final_output(json!("resumed")),
        ])),
    )
    .tool(tool.clone())
    .build()
    .unwrap();

    // Seed a valid v2 database so the raw pre-upgrade rows below sit in real v2 tables.
    let db = SqliteStore::open(&path).await.unwrap();
    let seed_id = db
        .accept(&agent, "seed", "k", json!("seed"), None)
        .await
        .unwrap();
    let mut seed_state = db.claim(seed_id).await.unwrap();
    seed_state.phase = Phase::Settled(Settlement::Cancelled);
    let outcome = db.commit(&seed_state).await.unwrap();
    seed_state.apply_commit(outcome).unwrap();
    db.close().await.unwrap();

    // Populate pre-upgrade rows at depth 65 (fast path) and 113 (envelope-verified legacy path),
    // plus a 126-deep standalone history entry whose wrapped `prior_context` hits serde_json's
    // 128-level recursion limit.
    let legacy_cases: Vec<_> = [65_usize, 113]
        .into_iter()
        .map(|depth| (depth, nest(depth), RunId::new_v4(), RunId::new_v4()))
        .collect();
    {
        let conn = Connection::open(&path).unwrap();
        for (depth, value, settled_id, pending_id) in &legacy_cases {
            insert_legacy_settled(
                &conn,
                &agent,
                &format!("legacy-{depth}"),
                *settled_id,
                value,
            );
            insert_legacy_pending(
                &conn,
                &agent,
                &tool,
                &format!("legacy-{depth}-pending"),
                *pending_id,
                &format!("wait-{depth}"),
                value,
            );
        }
        insert_legacy_settled(&conn, &agent, "legacy-126", RunId::new_v4(), &nest(126));
    }

    let db = SqliteStore::open(&path).await.unwrap();
    let mut verified = Vec::new();
    for (depth, deep, settled_id, pending_id) in &legacy_cases {
        let conv = format!("legacy-{depth}");
        let call_id = format!("wait-{depth}");
        let turn_agent = Agent::builder(
            "legacy-agent",
            Arc::new(ScriptedModel::new(vec![
                ModelResponse::final_output(json!(format!("followed-{depth}"))),
                ModelResponse::final_output(json!(format!("resumed-{depth}"))),
            ])),
        )
        .tool(tool.clone())
        .build()
        .unwrap();

        assert_eq!(db.status(*settled_id).await.unwrap().input, *deep);
        assert!(matches!(
            db.accept(&turn_agent, &conv, "reject-new-deep", deep.clone(), None)
                .await,
            Err(Error::Input(_))
        ));
        let next_id = db
            .accept(&turn_agent, &conv, "follow-up", json!("follow-up"), None)
            .await
            .unwrap();
        let mut next = db.claim(next_id).await.unwrap();
        assert_eq!(next.prior_context, vec![HistoryEntry::Input(deep.clone())]);
        turn_agent
            .drive(&mut next, &db, RunControl::default())
            .await
            .unwrap();
        assert_eq!(
            next.phase,
            Phase::Settled(Settlement::Completed(json!(format!("followed-{depth}"))))
        );

        assert!(matches!(
            db.resolve(*pending_id, &call_id, Resolution::Input(deep.clone()))
                .await,
            Err(Error::Input(_))
        ));
        db.resolve(*pending_id, &call_id, Resolution::Input(json!("ok")))
            .await
            .unwrap();
        let mut pending = db.claim(*pending_id).await.unwrap();
        turn_agent
            .drive(&mut pending, &db, RunControl::default())
            .await
            .unwrap();
        assert_eq!(
            pending.phase,
            Phase::Settled(Settlement::Completed(json!(format!("resumed-{depth}"))))
        );
        verified.push((*depth, next_id, *pending_id, deep.clone()));
    }

    // Real non-decodable boundaries are rejected before writing unreadable rows:
    // (1) 126-deep history entry decodes standalone (127 containers), yet fails in `prior_context`
    //     (`Vec<HistoryEntry>`, 128 containers),
    // (2) 125-deep operation argument in `checkpoints.progress` exceeds serde_json's limit.
    assert_eq!(db.history("legacy-126").await.unwrap().len(), 1);
    assert!(matches!(
        db.accept(&agent, "legacy-126", "follow-up", json!("hi"), None)
            .await,
        Err(Error::Input(_))
    ));
    let probe_id = db
        .accept(&agent, "boundary-op", "k", json!("start"), None)
        .await
        .unwrap();
    let mut bad_op_state = db.claim(probe_id).await.unwrap();
    bad_op_state.phase = Phase::Tools;
    bad_op_state.operations.push(Operation::new(
        ToolCall {
            id: "too-deep".into(),
            name: "ask".into(),
            arguments: nest(125),
        },
        tool.spec().clone(),
        "too-deep-key",
        OperationStatus::Pending,
    ));
    assert!(matches!(
        db.commit(&bad_op_state).await,
        Err(Error::Input(_))
    ));
    db.close().await.unwrap();

    // Everything written above deserializes cleanly on reopen.
    let reopened = SqliteStore::open(&path).await.unwrap();
    for (depth, next_id, pending_id, deep) in verified {
        assert_eq!(
            reopened.status(next_id).await.unwrap().prior_context,
            vec![HistoryEntry::Input(deep.clone())]
        );
        assert_eq!(
            reopened.status(pending_id).await.unwrap().phase,
            Phase::Settled(Settlement::Completed(json!(format!("resumed-{depth}"))))
        );
        assert_eq!(
            reopened.operations(pending_id).await.unwrap()[0]
                .call
                .arguments,
            deep
        );
    }
    reopened.close().await.unwrap();
}
