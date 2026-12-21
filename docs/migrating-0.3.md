# Migrating to 0.3

`0.3.0` tightens three public API contracts at compile time while keeping all stored SQLite, PostgreSQL, and JSON checkpoint formats wire-compatible with `0.2.x` rows. No database migration is required.

## 1. Distinct `RunId` and `SteeringId` newtypes

`RunId` and `SteeringId` are now distinct `#[serde(transparent)]` tuple structs wrapping `uuid::Uuid` rather than type aliases to `Uuid`. Passing a `SteeringId` where a `RunId` is expected (or vice versa) is now a compile error.

Existing UUID strings in JSON checkpoints, SQLite tables, PostgreSQL tables, and HTTP paths deserialize identically.

### Before (`0.2.x`)

```rust
let run_id: RunId = uuid::Uuid::new_v4();
let raw: uuid::Uuid = run_id;
```

### After (`0.3.x`)

```rust
let run_id = RunId::new_v4();
let from_raw = RunId::from(uuid);      // or RunId::from_uuid(uuid)
let raw: uuid::Uuid = run_id.into();   // or run_id.as_uuid() / run_id.into_uuid()
let parsed = RunId::parse_str(text)?;  // or text.parse::<RunId>()?
```

`SteeringId` provides the same constructors and `From<Uuid>` / `Into<Uuid>` conversions, with no direct conversion between `RunId` and `SteeringId`.

## 2. Immutable `Checkpoint::commit` with typed `CommitOutcome`

`Checkpoint::commit` now borrows `&RunState` immutably and returns `Result<CommitOutcome>` instead of taking `&mut RunState`. Unauthorized mutation of `RunState` fields during a commit is now prevented by the compiler.

### Before (`0.2.x`)

```rust
#[async_trait]
impl Checkpoint for MyCheckpoint {
    async fn commit(&self, state: &mut RunState) -> Result<()> {
        persist(state).await?;
        state.revision += 1;
        Ok(())
    }
}

// Direct store commit in tests or custom drivers:
store.commit(&mut state).await?;
```

### After (`0.3.x`)

```rust
#[async_trait]
impl Checkpoint for MyCheckpoint {
    async fn commit(&self, state: &RunState) -> Result<CommitOutcome> {
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::storage("revision counter overflowed"))?;
        persist(state, revision).await?;
        Ok(CommitOutcome::unchanged(revision))
    }
}

// Direct store commit in tests or custom drivers:
let outcome = store.commit(&state).await?;
state.apply_commit(outcome)?;
```

Steering-capable checkpoints return `CommitOutcome::steered(revision, entries)` on dispatch commits that applied queued instructions, or `CommitOutcome::reopened(revision)` on completed settlements reopened by queued steering. `Agent::drive` validates and applies the returned `CommitOutcome` automatically.

## 3. Provider-observed `GoogleCalendar::reminders()` and `agentRsTitle`

`GoogleCalendar::reminders` now returns `Result<Vec<ObservedReminder>>` instead of `Result<Vec<ReminderReceipt>>`. `ReminderReceipt` is reserved exclusively for approval-verified results from `create_reminder` and `GoogleCalendar::reconcile`, whereas `ObservedReminder` represents provider-observed events verified only against provider-stored private metadata (`agentRsScope`, `agentRsContract`, `agentRsKey`, `agentRsAt`, and `agentRsTitle` when present).

### Before (`0.2.x`)

```rust
let receipts: Vec<ReminderReceipt> = calendar.reminders(&cancel).await?;
```

### After (`0.3.x`)

```rust
let observed: Vec<ObservedReminder> = calendar.reminders(&cancel).await?;
```

`ObservedReminder` carries the same `reminder_id`, `title`, `at`, and `idempotency_key` fields.

**Fail-closed listing & rollback implications:**
- `reminders()` is intentionally fail-closed: if any event's `summary` was edited after creation so it no longer matches its recorded `agentRsTitle` marker (or violates one-time reminder shape), `reminders()` fails with `Error::Tool` rather than returning a partial or silently edited list. Use `reconcile()` when reconciling against an independently recorded approved `Operation`.
- Legacy reminders created by earlier releases before `agentRsTitle` was introduced (including `0.2.4` and `0.2.5`) remain readable by `reminders()` and reconcilable by `reconcile()` (which still rejects edited summaries by comparing against the approved `Operation`).
- **Rollback warning:** Rolling back to an earlier release without `agentRsTitle` support (such as `0.2.4` or `0.2.5`) after creating reminders with `agentRsTitle` will cause that older release to reject those newer reminders in `reconcile`, `reminders`, and duplicate-write checks because it expects the older 4-key `extendedProperties.private` map.

## 4. Behavioral and binding bounds (when upgrading from releases before these checks)

- **64-level JSON nesting depth bound on new data:** New run inputs, model outputs, tool arguments/results, resolutions, and agent bindings are bounded to at most 64 levels of JSON container nesting so newly persisted payloads stay well within `serde_json`'s 128-level recursion limit. Preexisting readable conversation histories and unsettled pending operations written before this bound was introduced remain readable, preserved in `prior_context`, and resumable without discarding data or editing the database: already-stored values up to 112 levels take a zero-allocation fast path, rare deeper legacy values (113–128 levels) are verified against the exact serialized envelope that will be written, and only envelopes that cannot be decoded within `serde_json`'s 128-level recursion limit are refused. If an existing `0.2.x` database already contains an unreadable record or a legacy conversation entry too deep to fit inside a new run's `prior_context`, do not hand-edit database tables: start new work under a fresh conversation ID (or archive the store and supersede the workflow) so existing rows stay intact for audit. See `docs/durability.md`.
- **`codemode` output-schema binding change:** `typed_tool` now generates output schemas with `schemars`'s serialization contract (`for_serialize()`), so `Option<T>` fields without `#[serde(skip_serializing_if = "Option::is_none")]` emit as required nullable properties (`T | null`) rather than optional (`?: T | null`), updating bound code-mode tool descriptions for those types. Finish in-flight durable runs bound before this change, or adopt the updated binding. See `docs/codemode.md`.
