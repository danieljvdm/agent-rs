# Agent Skills

`agent-rs` supports [Agent Skills](https://agentskills.io) (`SKILL.md` bundles) in two composable layers:

1. **Layer 1 (`Skill`):** Immutable, validated in-memory skill bundles decoupled from runtime filesystem I/O. Works programmatically with `default-features = false`; the default `skills` feature adds the `SKILL.md` YAML frontmatter codec (`Skill::parse`, `Skill::from_files`, `Skill::to_files`) and hardened local directory loaders (`Skill::from_dir`, `Skills::discover_dir`).
2. **Layer 2 (`Skills`):** Catalog assembly supporting static preloading (`<skills>`), progressive discovery (`<available_skills>` + in-memory `read_skill` tool), manual-only skills, and build-time-validated deterministic activation (`activate_slash_commands` and `activate_when`) so smaller and local models do not miss triggers.

## Quick example

```rust
use std::sync::Arc;
use agent_rs::{Agent, ContextWindow, ScriptedModel, Skill, SkillRequest, Skills};

# fn example() -> agent_rs::Result<()> {
let core = Skill::new("style", "Core style guide", "Keep functions small and pure.")?;
let postgres = Skill::new("postgres", "PostgreSQL migrations", "Use concurrent indexes.")?;
let release = Skill::new("release", "Release checklist", "Verify tags and changelog.")?
    .with_disable_model_invocation(true);

let skills = Skills::new()
    .preload([core])?
    .on_demand([postgres])?
    .manual([release])?
    .activate_slash_commands()
    .activate_when("postgres", "sql-v1", |req: SkillRequest<'_>| {
        req.texts().any(|t| t.contains("migration") || t.contains("SELECT "))
    })?;

let _agent = Agent::builder("worker-v1", Arc::new(ScriptedModel::new(vec![])))
    .instructions("Complete the engineering task.")
    .skills(skills)
    .context_window(ContextWindow::new(32_768))
    .build()?;
# Ok(()) }
```

## Loading modes and isolation

| Mode | Static prompt | `read_skill` schema | Activation |
| --- | --- | --- | --- |
| `preload` | Full body in `<skills>` | Included only if bundling files | Always active |
| `on_demand` | Name + description in `<available_skills>` | Listed | Model `read_skill`, slash commands, or `activate_when` |
| `manual` | Hidden | Never advertised | Root runs only (`is_root == true`) via slash commands or `activate_when` |

- `disable-model-invocation: true` skills are rejected by `.preload(...)` and `.on_demand(...)` unless explicitly cleared via `.with_disable_model_invocation(false)`. `Skills::discover_dir` automatically routes them to `manual`.
- `Manual` skills are never activated on attached subagent child runs (`SkillRequest::is_root == false`), even if an `activate_when` predicate returns `true`. Calling `read_skill` on an inactive `Manual` skill returns the same generic error as an unknown skill without leaking existence or file lists.
- `allowed-tools` frontmatter is advisory metadata only and never grants permissions or bypasses `ToolSpec::requires_approval` or `Authorizer`.

## `read_skill`, structured output, and `ContextWindow`

- `read_skill` is registered only when `!without_reader_tool` and at least one skill is `on_demand` or bundles supporting `files`.
- `read_skill` returns `ToolOutput::Failed` for argument typos, unknown or inactive skills, missing paths, and binary files without failing the run. Reading `"SKILL.md"` for a skill already in `<skills>`, `<active_skills>`, or an uncompacted earlier `read_skill` exchange returns `{"already_active": true}`; once a `HistoryEntry::Compaction` covers that earlier exchange, `read_skill` returns the full instructions again.
- `LlamaModel` agents with non-text structured output (e.g. `.output::<u64>()`) reject registering `read_skill` at `AgentBuilder::build`, because `llama-server` cannot combine JSON output grammars with tool calls; use `.without_reader_tool()` with preloaded/manual skills or use string/`Value` output.
- Active skills compose onto the turn-scoped `ModelRequestRef::instructions` (with zero change to the `Model` trait or wire adapters) and are included in `ContextWindow` overhead, summary calls, tool `result_budget`, post-`Steered` compaction checks, and usage-anchor invalidation.

## Filesystem and YAML hardening (`skills` feature)

- `Skill::parse` strips an optional UTF-8 BOM, normalizes CRLF, enforces size/depth/event/duplicate-key bounds via streaming YAML 1.2 events, rejects anchors, aliases, and tags, and preserves unknown keys in `frontmatter.extensions`.
- `Skill::to_files` emits block-style YAML with quoted keys and JSON-quoted scalars compatible with both YAML 1.2 and StrictYAML parsers.
- `Skill::from_dir` permits a symlinked skill root directory (and non-matching directory basenames), skips dot-prefixed hidden entries, rejects interior symlinks and non-regular files (FIFOs, sockets, devices) before opening, opens regular files with `O_NOFOLLOW` on Unix, and bounds visited entries, directory depth, per-file bytes, and total bundle bytes.

## Durable bindings

Agents built without `.skills(...)` keep byte-identical `Agent::binding()` values, prompts, and context estimates. When `.skills(...)` is configured, `binding["skills"]` records the schema version, reader tool name (or `null`), slash-command setting, rule versions, and sorted skill modes and canonical SHA-256 digests.
