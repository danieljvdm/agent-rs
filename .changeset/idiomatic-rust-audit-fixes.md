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

- **64-level JSON nesting depth bound:** Accepted inputs, model outputs, tool arguments/results, resolutions, bindings, and committed progress are now bounded to at most 64 levels of JSON container nesting so persisted envelopes always deserialize within `serde_json`'s 128-level limit. Preexisting settled `0.2.x` runs remain readable (`status`/`history`/`operations`) as long as their persisted JSON fits `serde_json`'s decoder limit; if an unsettled pre-upgrade run holds deeper than 64-level values in its current operations or pending response, finish it before upgrading or cancel/reconcile it with bounded (≤ 64-level) values so subsequent commits succeed. See `docs/durability.md`.
- **`codemode` output-schema binding change:** `typed_tool` now generates output schemas with `schemars`'s serialization contract (`for_serialize`), so `Option<T>` fields without `#[serde(skip_serializing_if = "Option::is_none")]` are emitted as required nullable properties (`T | null`) rather than optional (`?: T | null`), updating bound code-mode tool descriptions for those types. Finish in-flight durable runs bound to affected code-mode tools before upgrading, or adopt the updated binding. See `docs/codemode.md`.
