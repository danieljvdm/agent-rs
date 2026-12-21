---
default: minor
---

# Harden runtime budgets, durable storage, adapters, and prompt cost

- Enforce parent tool-call limits across delegated subagents and ordinary sibling calls without overflowing unlimited parallel budgets.
- Preserve exact floating-point temperatures, `Value::Null` final outputs, bounded JSON nesting depth, immutable conversation ownership, checkpoint revision/phase integrity, and key-order-independent idempotency across Memory, SQLite, and PostgreSQL stores.
- Reject foreign or unsupported SQLite databases read-only before changing journal mode or schema; make `Host::shutdown` and `SqliteStore::close` repeatable and cancel-safe; fix `Host` scheduler panic/drain surfacing and PostgreSQL session-loss teardown.
- Isolate malformed/oversized OpenAI error bodies, rebase output schemas at schema positions only, classify unsent MCP requests as known failures without closing healthy connections, validate zero QuickJS memory budgets and empty log lines, preserve strict call-issue order in code mode, validate Google Calendar pages/titles, and keep compaction fallback summaries within the UTF-8 byte ceiling.
- Add `Resolution::approve()`/`Resolution::deny()`, `#[must_use]` on builder/value types, and avoid unused prompt estimation, quadratic history/derived trimming, unnecessary tool-result clones, and eager sentence allocations.

### Upgrade and migration notes

- **64-level JSON nesting depth bound on new data:** New run inputs, model outputs, tool arguments/results, resolutions, and agent bindings are bounded to at most 64 levels of JSON container nesting. Preexisting readable `0.2.x` conversation histories and unsettled pending operations up to 112 value levels remain readable, preserved in `prior_context`, and resumable without discarding data or editing the database (ensuring every persisted envelope stays safely under `serde_json`'s 128-level decoder limit). See `docs/durability.md`.
- **`codemode` output-schema binding change:** `typed_tool` now generates output schemas with `schemars`'s serialization contract (`for_serialize`), so `Option<T>` fields without `#[serde(skip_serializing_if = "Option::is_none")]` are emitted as required nullable properties (`T | null`) rather than optional (`?: T | null`), updating bound code-mode tool descriptions for those types. Finish in-flight durable runs bound to affected code-mode tools before upgrading, or adopt the updated binding. See `docs/codemode.md`.
- **Google Calendar `agentRsTitle` metadata and rollback:** New reminders now record `agentRsTitle` in `extendedProperties.private`. `GoogleCalendar::reminders()` is intentionally fail-closed on edited titles (failing with `Error::Tool` if an event's `summary` no longer matches `agentRsTitle`) and verifies provider-stored metadata only; use `reconcile` to verify against an independently approved `Operation`. Legacy `0.2.4` reminders lacking `agentRsTitle` remain readable and reconcilable, but rolling back to `0.2.4` after creating reminders with this release will cause `0.2.4` to reject those newer events because `0.2.4` expects the older 4-key private metadata map.
