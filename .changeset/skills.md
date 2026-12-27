---
default: minor
---

# Add Agent Skills support behind the `skills` feature

Add `skills::Skill` and `skills::Skills` to load validated `SKILL.md` bundles from memory or disk, render `<skill>` prompts and `<available_skills>` catalogs, and expose a stateless `read_skill` tool for progressive discovery.
