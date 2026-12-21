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

## 3. Provider-observed `GoogleCalendar::reminders()`

`GoogleCalendar::reminders` now returns `Result<Vec<ObservedReminder>>` instead of `Result<Vec<ReminderReceipt>>`. `ReminderReceipt` is reserved exclusively for approval-verified results from `create_reminder` and `GoogleCalendar::reconcile`, whereas `ObservedReminder` represents provider-observed events verified only against provider-stored private metadata.

### Before (`0.2.x`)

```rust
let receipts: Vec<ReminderReceipt> = calendar.reminders(&cancel).await?;
```

### After (`0.3.x`)

```rust
let observed: Vec<ObservedReminder> = calendar.reminders(&cancel).await?;
```

`ObservedReminder` carries the same `reminder_id`, `title`, `at`, and `idempotency_key` fields.

## 4. Behavioral and binding bounds (when upgrading from `0.2.4`)

- **64-level JSON nesting depth bound:** Inputs, model outputs, tool arguments/results, resolutions, bindings, and committed progress are bounded to at most 64 levels of JSON container nesting so persisted envelopes always deserialize within `serde_json`'s 128-level recursion limit. Preexisting settled `0.2.x` runs remain readable (`status`/`history`/`operations`) as long as their persisted JSON fits `serde_json`'s decoder limit. If an unsettled pre-upgrade run carries values deeper than 64 levels in its current operations or pending response, finish it before upgrading or cancel/reconcile it with bounded (≤ 64-level) values so later commits succeed. See `docs/durability.md`.
- **`codemode` output-schema binding change:** `typed_tool` now generates output schemas with `schemars`'s serialization contract (`for_serialize()`), so `Option<T>` fields without `#[serde(skip_serializing_if = "Option::is_none")]` emit as required nullable properties (`T | null`) rather than optional (`?: T | null`), updating bound code-mode tool descriptions for those types. Finish in-flight durable runs bound to affected code-mode tools before upgrading, or adopt the updated binding. See `docs/codemode.md`.
