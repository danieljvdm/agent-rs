# Changelog

## 0.3.3 (2026-12-27)

### Features

#### Add Agent Skills support behind the `skills` feature

Add `skills::Skill` and `skills::Skills` to load validated `SKILL.md` bundles from memory or disk, render `<skill>` prompts and `<available_skills>` catalogs, and expose a stateless `read_skill` tool for progressive discovery.

## 0.3.2 (2026-12-23)

### Features

#### Borrow model requests and cut per-turn overhead

Add `ModelRequestRef` and `Model::stream_borrowed` so adapters can read or encode history without cloning every entry on each turn, implemented for `ScriptedModel`, `OpenAiModel`, `OpenAiResponsesModel`, and `LlamaModel`. Also skip idle cleanup timers, unbox in-memory checkpoints and default authorization, avoid redundant response clones, and run lone tool calls without allocating a `FuturesUnordered` queue.

## 0.3.1 (2026-12-23)

### Fixes

#### Make turns and SQLite commits cheaper

Measure each history entry once per run instead of on every turn, skip timer and cancellation registration for work that is ready at once, and stop rewriting SQLite indexes a commit does not change. Four tool rounds over a 1,024-entry conversation spend about 38% less engine time.

## 0.3.0 (2026-12-21)

### Breaking Changes

#### Make `RunId`/`SteeringId`, `Checkpoint`, and `GoogleCalendar::reminders` type-safe

- Change `RunId` and `SteeringId` from `uuid::Uuid` aliases to distinct `#[serde(transparent)]` newtypes so run and steering IDs cannot be swapped while preserving wire and database compatibility with `0.2.x` rows.
- Change `Checkpoint::commit` to take `&RunState` and return `Result<CommitOutcome>` (with `CommitEffect::{Unchanged, Steered, Reopened}` and `RunState::apply_commit`), making unauthorized checkpoint mutation unrepresentable at compile time.
- Change `GoogleCalendar::reminders` to return `Vec<ObservedReminder>`, reserving `ReminderReceipt` for approval-verified `create_reminder` and `reconcile` outcomes.

See `docs/migrating-0.3.md` for migration examples.

### Features

#### Harden runtime budgets, durable storage, adapters, and prompt cost

- Enforce parent tool-call limits across delegated subagents and sibling calls without overflowing unlimited parallel budgets.
- Preserve exact floating-point temperatures, `Value::Null` final outputs, bounded JSON nesting depth, immutable conversation ownership, checkpoint integrity checks, and key-order-independent idempotency across Memory, SQLite, and PostgreSQL stores.
- Reject foreign or unsupported SQLite databases read-only before changing journal mode or schema; make `Host::shutdown` and `SqliteStore::close` repeatable and cancel-safe; fix `Host` scheduler panic/drain error reporting and PostgreSQL session teardown.
- Bound malformed/oversized OpenAI error bodies, rebase schemas at schema positions only, report unsent MCP requests as known failures without closing healthy connections, validate zero QuickJS memory budgets and empty log lines, preserve call-issue order in code mode, validate Google Calendar pages/titles (`agentRsTitle`), and keep compaction fallback summaries within the UTF-8 byte ceiling.
- Add `Resolution::approve()`/`Resolution::deny()`, `#[must_use]` on builder/value types, and eliminate unused prompt estimation, quadratic history/derived trimming, unnecessary tool-result clones, and eager sentence allocations.

#### Upgrade notes

- **JSON nesting depth bound (64 levels for new data):** Preexisting readable histories and pending operations remain usable; envelopes exceeding `serde_json`'s 128-level limit are refused. For unreadable preexisting `0.2.x` records, start a new conversation ID rather than editing database rows. See `docs/durability.md`.
- **`codemode` output schemas:** `typed_tool` now derives output schemas with `for_serialize()`, emitting `Option<T>` without `skip_serializing_if` as required nullable (`T | null`). Finish in-flight bound runs or adopt the updated binding. See `docs/codemode.md`.
- **Google Calendar `agentRsTitle`:** `reminders()` fails closed on edited summaries and verifies provider-stored metadata only (use `reconcile()` against an approved `Operation`). Legacy events remain readable/reconcilable, but rolling back to a release before `agentRsTitle` (such as `0.2.4` or `0.2.5`) will reject newly created events.

## 0.2.5 (2026-12-21)

### Fixes

#### Size post-assembly output room from included derived context

After compaction, a large context policy allowance could leave only one token for a reply. The engine now counts the derived context included in the request and keeps the existing safety margin.

## 0.2.4 (2026-11-24)

### Fixes

#### Eliminate compaction dead zone on multi-run conversations

Align `ContextWindow::compaction_due` and `output_room` so multi-run conversations trigger compaction before `max_tokens` can collapse to `1`.

## 0.2.3 (2026-11-20)

### Features

#### Add `CodeMode::description`

`CodeMode::description(text)` replaces the parent tool description, so callers that discover action signatures on demand can keep the prompt short while keeping `CodeMode`'s child result mapping.

## 0.2.2 (2026-11-18)

### Fixes

#### A closed SQLite store can be reopened at once

`SqliteStore` now unlocks its `.lock` file when it closes or is dropped, instead of relying on the
file closing. A process the host spawned while the store was open could hold a duplicate of the
descriptor until it exec'd, keeping the lock held after `close()`, so reopening the same path failed
with `Error::StoreBusy`.

## 0.2.1 (2026-11-18)

### Features

#### Help a model recover in code mode

Declare result types made of named structs instead of `unknown`, with a type that several tools share declared once; this changes a code mode tool's description, and so the binding of an agent that has one. Answer a script stopped by its call limits, a delegation the run can no longer afford, and a call without a `code` string with an error that says what to change, the last instead of failing the run.

## 0.2.0 (2026-11-15)

### Breaking Changes

#### Describe tool results with an output schema

Read a tool's result schema from `Tool::output_schema`: `typed_tool` derives it from the output type, which must now implement `JsonSchema`, and an MCP tool's wraps the server's declared output schema. Code mode declares each function's return type from it instead of `unknown`; `codemode::description` now takes the tools and `codemode::declaration` takes the output schema beside the spec.

### Features

#### Keep conversations inside the model's context window

Name the model's context window with `AgentBuilder::context_window(ContextWindow::new(tokens))`. Before a turn that would not fit, the engine replaces the oldest part of the context with a summary the model writes, recorded as `HistoryEntry::Compaction`, and it tells each tool call how much room its result has (`ToolContext::max_output_bytes`), refusing a result that does not fit with an error the model can act on. Adapters report a request the provider rejects for its size as `Error::ContextOverflow`, including from other providers behind OpenAI-compatible endpoints, and the engine answers it once per turn by compacting and making the turn again. `ModelRequest::allow_tool_calls`, `ProgressKind::CompactionStarted`, `ProgressKind::Compacted` and `LlamaModel::context_window` are new. See `docs/context-compaction.md`.

## 0.1.3 (2026-11-12)

### Features

#### Add code mode

With the `codemode` feature, `codemode::CodeMode` builds a subagent the model calls with JavaScript that calls the agent's other tools as async functions and returns one value. Each round of calls is a durable tool batch of the script's child run, so calls keep their authorization, approval, retry policy, budgets and crash recovery; each turn replays the script in a fresh, deterministic QuickJS interpreter against the recorded rounds. See `docs/codemode.md`. `codemode::Subprocess` runs the interpreter in a process of its own per turn, the `agent-rs-quickjs` binary or any binary that calls `codemode::serve`.

#### Replace earlier runs' tool results in context

Implement `ContextPolicy::prior_result` to send later runs of a conversation a compact reference, such as IDs and a count, in place of a tool result an earlier run recorded. It is told how many runs back each result is, so the latest can stay whole. Stored history and a run's own results are untouched. A custom `DurableStore` should now bound prior context with `Agent::prior_context` and `Agent::new_run_from`.

## 0.1.2 (2026-11-12)

### Features

#### Add content-free engine tracing

Expose run, model, and tool timings and outcomes through `tracing`, with safe call identifiers and warnings for timeouts, failed cleanup, recovery, and unknown effects. Keep message content out of telemetry and preserve no-subscriber allocation budgets.

## 0.1.1 (2026-11-11)

### Features

#### Encrypt the SQLite store with a key

`SqliteStore::open_with(path, SqliteOptions::default().with_key(SqliteKey::new(bytes)))` encrypts
the database file and its write-ahead log with a 256-bit key you supply. It needs the new
`sqlcipher` feature, which builds SQLite as SQLCipher. Opening with a key on a build without
encryption fails instead of writing an unencrypted file, and a key that does not open the file
is reported as `Error::Config`. `SqliteStore::open` is unchanged.

#### Run agents on a local llama.cpp server

Use `openai::LlamaModel` to run agents on llama.cpp's `llama-server`: string outputs stream as plain text, other outputs are grammar-constrained, and the server's error messages are reported. A reasoning model's thinking streams as the new `ProgressKind::ReasoningDelta`.

## 0.1.0 (2026-11-11)

Initial release.
