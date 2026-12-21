---
default: major
---

# Make `RunId`/`SteeringId`, `Checkpoint`, and `GoogleCalendar::reminders` type-safe

- Change `RunId` and `SteeringId` from `uuid::Uuid` aliases to distinct `#[serde(transparent)]` newtypes so run and steering IDs cannot be swapped while preserving wire and database compatibility with `0.2.x` rows.
- Change `Checkpoint::commit` to take `&RunState` and return `Result<CommitOutcome>` (with `CommitEffect::{Unchanged, Steered, Reopened}` and `RunState::apply_commit`), making unauthorized checkpoint mutation unrepresentable at compile time.
- Change `GoogleCalendar::reminders` to return `Vec<ObservedReminder>`, reserving `ReminderReceipt` for approval-verified `create_reminder` and `reconcile` outcomes.

See `docs/migrating-0.3.md` for migration examples.
