# Agent Skills

The `skills` feature loads [Agent Skills](https://agentskills.io) (`SKILL.md` plus optional bundled UTF-8 files) and connects them to `agent-rs`'s existing seams without adding engine state:

| Pattern | Seam | Helper |
| --- | --- | --- |
| Progressive discovery | `AgentBuilder::instructions` + `.tool(...)` | `skills.catalog()` and `skills.tool()` (`read_skill`) |
| Always-on preload | `AgentBuilder::instructions` | `skill.prompt()` |
| Per-run or mid-run injection | `agent.run` / `host.submit` / `host.steer` | `skill.prompt()` |

Enable the feature in `Cargo.toml` (adds `yaml-rust2` only):

```toml
agent-rs = { version = "0.3", features = ["skills"] }
```

## Progressive discovery

Load a directory of skill folders, put the compact `<available_skills>` index in system instructions, and register `read_skill`:

```rust,no_run
use std::sync::Arc;
use agent_rs::{Agent, Model, skills::Skills};

fn build(model: Arc<dyn Model>) -> agent_rs::Result<Agent> {
    let skills = Skills::from_dir("skills")?;
    let instructions = format!("Be concise.\n\n{}", skills.catalog());
    Agent::builder("assistant-v1", model)
        .instructions(instructions)
        .tool(skills.tool())
        .build()
}
```

When a task matches a catalog entry, the model calls `read_skill({ "name": "code-review" })` to fetch the skill's instructions and bundled file list, and `read_skill({ "name": "code-review", "path": "references/checklist.md" })` to read a supporting file. Malformed calls, unknown names, or missing paths return `ToolOutput::Failed` with the valid options so the model can self-correct without failing the run.

## Deterministic loading

When a model must always follow a skill, or when your application selects a skill deterministically (for example via a slash command or routing rule), render `skill.prompt()` directly:

- **Every run:** append `skill.prompt()` to `AgentBuilder::instructions`.
- **One run:** include `skill.prompt()` in the input passed to `agent.run` or `host.submit`.
- **Mid-run:** queue `skill.prompt()` via `host.steer` (pinned across compaction for that run).

Set `disable-model-invocation: true` in `SKILL.md` frontmatter (or `Skill::with_disable_model_invocation(true)`) to hide a manual-only skill from `Skills::catalog` and the tool's `enum` while keeping its bundled files readable via `read_skill` once injected.

## Format and bounds

Each skill directory contains `SKILL.md` with leading `---` YAML frontmatter (`name`, `description`, optional `disable-model-invocation`; unknown keys are ignored) and a Markdown body. `Skill::from_dir` skips dot-prefixed entries and non-UTF-8 binary files, rejects symlinks resolving outside the skill directory, and enforces a 1 MiB bundle limit across instructions and bundled files.
