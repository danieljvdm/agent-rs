---
default: minor
---

# Borrow model requests and cut per-turn overhead

Add `ModelRequestRef` and `Model::stream_borrowed` so adapters can read or encode history without cloning every entry on each turn, implemented for `ScriptedModel`, `OpenAiModel`, `OpenAiResponsesModel`, and `LlamaModel`. Also skip idle cleanup timers, unbox in-memory checkpoints and default authorization, avoid redundant response clones, and run lone tool calls without allocating a `FuturesUnordered` queue.
