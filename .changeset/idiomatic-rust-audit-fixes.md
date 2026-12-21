---
default: minor
---

# Harden runtime budgets, durable storage, adapters, and prompt cost

- Enforce parent tool-call limits across delegated subagents and sibling calls without overflowing unlimited parallel budgets.
- Preserve exact floating-point temperatures, `Value::Null` final outputs, bounded JSON nesting depth, immutable conversation ownership, checkpoint integrity checks, and key-order-independent idempotency across Memory, SQLite, and PostgreSQL stores.
- Reject foreign or unsupported SQLite databases read-only before changing journal mode or schema; make `Host::shutdown` and `SqliteStore::close` repeatable and cancel-safe; fix `Host` scheduler panic/drain error reporting and PostgreSQL session teardown.
- Bound malformed/oversized OpenAI error bodies, rebase schemas at schema positions only, report unsent MCP requests as known failures without closing healthy connections, validate zero QuickJS memory budgets and empty log lines, preserve call-issue order in code mode, validate Google Calendar pages/titles (`agentRsTitle`), and keep compaction fallback summaries within the UTF-8 byte ceiling.
- Add `Resolution::approve()`/`Resolution::deny()`, `#[must_use]` on builder/value types, and eliminate unused prompt estimation, quadratic history/derived trimming, unnecessary tool-result clones, and eager sentence allocations.

### Upgrade notes

- **JSON nesting depth bound (64 levels for new data):** Preexisting readable histories and pending operations remain usable; envelopes exceeding `serde_json`'s 128-level limit are refused. For unreadable preexisting `0.2.x` records, start a new conversation ID rather than editing database rows. See `docs/durability.md`.
- **`codemode` output schemas:** `typed_tool` now derives output schemas with `for_serialize()`, emitting `Option<T>` without `skip_serializing_if` as required nullable (`T | null`). Finish in-flight bound runs or adopt the updated binding. See `docs/codemode.md`.
- **Google Calendar `agentRsTitle`:** `reminders()` fails closed on edited summaries and verifies provider-stored metadata only (use `reconcile()` against an approved `Operation`). Legacy events remain readable/reconcilable, but rolling back to a release before `agentRsTitle` (such as `0.2.4` or `0.2.5`) will reject newly created events.
