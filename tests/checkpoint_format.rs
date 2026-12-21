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

#[tokio::test]
async fn difficult_decimals_and_temperature_round_trip_and_drive() {
    let dir = TempDir::new().unwrap();
    let db = SqliteStore::open(dir.path().join("decimals.sqlite"))
        .await
        .unwrap();
    let agent = Agent::builder(
        "temp-test",
        Arc::new(ScriptedModel::new(vec![ModelResponse::final_output(
            json!(1),
        )])),
    )
    .config(ModelConfig::new("scripted").with_temperature(0.11))
    .build()
    .unwrap();
    let input = json!(1.0000000000000007_f64);
    let id = db
        .accept(&agent, "c", "k", input.clone(), None)
        .await
        .unwrap();
    let mut state = db.claim(id).await.unwrap();
    assert_eq!(state.input, input);
    agent
        .drive(&mut state, &db, RunControl::default())
        .await
        .unwrap();
    assert_eq!(state.phase, Phase::Settled(Settlement::Completed(json!(1))));
    let loaded = db.status(id).await.unwrap();
    assert_eq!(loaded.input, input);
    db.close().await.unwrap();
}

#[tokio::test]
async fn null_final_output_round_trips_and_legacy_tool_turns_decode_unchanged() {
    let dir = TempDir::new().unwrap();
    let db = SqliteStore::open(dir.path().join("null.sqlite"))
        .await
        .unwrap();
    let agent = Agent::builder(
        "null-test",
        Arc::new(ScriptedModel::new(vec![ModelResponse::final_output(
            serde_json::Value::Null,
        )])),
    )
    .build()
    .unwrap();
    let id = db.accept(&agent, "c", "k", json!("q"), None).await.unwrap();
    let mut state = db.claim(id).await.unwrap();
    agent
        .drive(&mut state, &db, RunControl::default())
        .await
        .unwrap();
    assert_eq!(
        state.phase,
        Phase::Settled(Settlement::Completed(serde_json::Value::Null))
    );
    // Compare decoded RunState history, not re-encoded JSON.
    let loaded = db.status(id).await.unwrap();
    assert_eq!(state.history, loaded.history);
    assert_eq!(db.history("c").await.unwrap(), state.history);
    db.close().await.unwrap();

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
