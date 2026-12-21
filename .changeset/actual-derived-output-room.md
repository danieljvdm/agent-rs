---
default: patch
---

# Size `ModelRequest::remaining_tokens` using fitted derived context

Use the assembled turn's fitted derived context instead of the `ContextPolicy` maximum cap when sizing a request's output allowance after context assembly, so unanchored turns such as the first turn after compaction do not starve `remaining_tokens` when actual derived context is small.
