//! Context assembly: which history reaches the model on each turn, and what an optional
//! [`ContextPolicy`] adds beside it.
use crate::{Error, HistoryEntry, Result, RunId, RunState, ToolCall, ToolResult};
use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;
use std::{io, sync::Arc};
use tokio_util::sync::CancellationToken;

/// What [`ContextPolicy::prepare`] receives for one model turn.
#[non_exhaustive]
pub struct ContextRequest<'a> {
    /// Identifies the run to [`ContextPolicy::cleanup`].
    pub run_id: RunId,
    /// The run's conversation, for policies that keep per-conversation state.
    pub conversation_id: &'a str,
    /// The run's current input.
    pub input: &'a Value,
    /// The derived-context cap given to `AgentBuilder::context_policy`.
    pub max_bytes: usize,
}
impl<'a> ContextRequest<'a> {
    /// A request for calling a policy outside the engine: in its own tests, or from a policy that
    /// composes others. The engine builds the request for every turn it runs.
    pub fn new(
        run_id: RunId,
        conversation_id: &'a str,
        input: &'a Value,
        max_bytes: usize,
    ) -> Self {
        Self {
            run_id,
            conversation_id,
            input,
            max_bytes,
        }
    }
}

/// One tool result an earlier run of the conversation recorded, as
/// [`ContextPolicy::prior_result`] receives it.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct PriorResult<'a> {
    /// The call the earlier run's model made.
    pub call: &'a ToolCall,
    /// The result recorded for it.
    pub result: &'a ToolResult,
    /// How many runs the conversation accepted after the one that recorded this result, not
    /// counting the run being accepted: 0 for the latest earlier run, whose results a follow-up
    /// most often refers to. Counted by the inputs between the result and the end of history.
    pub runs_since: usize,
}
impl<'a> PriorResult<'a> {
    /// A prior result for calling a policy outside the engine: in its own tests, or from a
    /// policy that composes others. The engine builds one for every result it offers.
    pub fn new(call: &'a ToolCall, result: &'a ToolResult, runs_since: usize) -> Self {
        Self {
            call,
            result,
            runs_since,
        }
    }
}

/// Optional policy for what reaches the model on each turn, set with
/// [`AgentBuilder::context_policy`](crate::AgentBuilder::context_policy). Without one the engine
/// sends the default context described below and makes no calls through this trait.
///
/// # Contract
///
/// **History.** A turn sends whole entries of the run's prior context followed by its own
/// history, in their original order; an exchange always keeps its tool calls with their results.
/// - Pinned, always sent: the run's current input, its latest exchange, each
///   [`HistoryEntry::Steering`] instruction of the run's own history, and each entry of the run's
///   own history for which [`pinned`](Self::pinned) returns true. Prior context is never pinned
///   and `pinned` is not consulted for it. Steering is pinned with or without a policy, so a
///   policy never needs to pin it.
/// - Everything else may be dropped. Unpinned entries are taken newest first while they fit; the
///   first that does not fit ends the selection, so an older entry never displaces a newer one.
/// - If the pinned entries alone exceed `max_context_bytes`, the turn fails with
///   [`Error::Context`] and the run settles as failed. Pinned entries are never dropped.
///
/// **Prior context.** A run is accepted with the newest entries of its conversation, written by
/// earlier runs, that fit `max_context_bytes`. [`prior_result`](Self::prior_result) may replace
/// the value of any tool result among them, for example a page of records with their IDs and a
/// count, so a later run pays for a reference where the earlier run paid for the data.
/// - Only the value changes. The exchange keeps its response, each call's name and arguments, and
///   each result's call ID and error flag, so calls never lose their results. A result is offered
///   with the call of its exchange that has its call ID; one with no such call is sent as
///   recorded.
/// - Replacement happens once, at acceptance, before an entry is measured: replaced entries leave
///   room for older ones, and the run records what it will send, on every turn and after a
///   restart.
/// - The conversation's stored history is never rewritten, and results of the run's own history
///   are never replaced.
/// - Acceptance reads stored history, newest first, until an entry does not fit as the run will
///   send it. Without a policy that is at most `max_context_bytes` of history. With one that
///   replaces results it is as much recorded history as fills the limit once replaced, read and
///   decoded on every acceptance, which a store may do inside a transaction. Set
///   `max_context_bytes` to what the model should receive; the default is far more than that.
///
/// **Derived context.** [`prepare`](Self::prepare) may return lower-trust reference data, such as
/// summaries or retrieved items, highest priority first. It reaches the model in
/// `ModelRequest::derived_context`, is never appended to history and is never checkpointed.
/// - Items are kept in order while their JSON array fits the policy's cap; an item that does not
///   fit is skipped and later items may still be kept.
/// - If the pinned history does not fit beside the kept items, the lowest-priority items are
///   dropped until it does. Derived context never evicts pinned history or fails a turn.
/// - Kept items shrink the budget left for unpinned history.
///
/// **The limit.** `max_context_bytes` bounds the encoded JSON array of history plus the encoded
/// array of derived items, which costs nothing when empty. Instructions, tool specs, the output
/// schema and provider framing are outside it.
///
/// **Lifecycle.** `prepare` runs once per model turn, after the turn's dispatch checkpoint and
/// inside the model operation's deadline and active-time reservation. Cancellation and the
/// deadline drop its future, and `cancel` fires when the operation ends, for work handed to other
/// tasks. An error fails the turn. [`cleanup`](Self::cleanup) then runs after every model
/// operation, beside `Model::cleanup` and within `cleanup_timeout_ms`; no work may outlive it.
///
/// **Binding.** [`binding`](Self::binding) and the cap are part of `Agent::binding`, so a
/// persisted run is never resumed under a different policy. It is read once, when the agent is
/// built. Describe everything that changes what the policy replaces, pins or prepares, stably and
/// without credentials.
#[async_trait]
pub trait ContextPolicy: Send + Sync {
    /// Stable, credential-free configuration included in the durable agent binding.
    fn binding(&self) -> Value;
    /// What a run's model sees in place of a tool result an earlier run of the conversation
    /// recorded. `None`, the default, sends the result as recorded. Called once per prior result
    /// when a run is accepted, which a store may do inside a transaction: keep it cheap and a
    /// pure function of its argument.
    ///
    /// ```
    /// # use agent_rs::*;
    /// # use serde_json::{Value, json};
    /// /// The run after a search still sees its items. Later runs see which items it returned,
    /// /// and search again to read them.
    /// struct ItemReferences;
    /// impl ContextPolicy for ItemReferences {
    ///     fn binding(&self) -> Value {
    ///         json!("item-references-v1")
    ///     }
    ///     fn prior_result(&self, prior: PriorResult<'_>) -> Option<Value> {
    ///         if prior.runs_since == 0 || prior.call.name != "search_items" || prior.result.is_error {
    ///             return None;
    ///         }
    ///         let items = prior.result.value.get("items")?.as_array()?;
    ///         let ids: Vec<_> = items.iter().filter_map(|item| item.get("id")).collect();
    ///         Some(json!({"omitted": "item bodies", "count": items.len(), "item_ids": ids}))
    ///     }
    /// }
    /// ```
    fn prior_result(&self, _prior: PriorResult<'_>) -> Option<Value> {
        None
    }
    /// Whether an entry of the run's own history must survive truncation. Called several times
    /// per entry on every turn: keep it cheap and a pure function of the entry.
    fn pinned(&self, _entry: &HistoryEntry) -> bool {
        false
    }
    /// Derived context for this turn, highest priority first.
    async fn prepare(
        &self,
        _request: ContextRequest<'_>,
        _cancel: CancellationToken,
    ) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
    /// Release run-owned work after each model operation, however it ended.
    async fn cleanup(&self, _run_id: RunId) -> Result<()> {
        Ok(())
    }
}

/// Counts serialized bytes without buffering them.
struct Counter(usize);
impl io::Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0 += bytes.len();
        Ok(())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
/// Length of the compact JSON encoding, measured without allocating it.
///
/// For the crate's JSON types, which cannot fail to encode: the counter never fails to write,
/// and a `Value` has only string keys and finite numbers.
pub(crate) fn encoded_len<T: Serialize + ?Sized>(value: &T) -> usize {
    #[cfg(test)]
    ENCODINGS.with(|count| count.set(count.get() + 1));
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, value).expect("JSON values always encode");
    counter.0
}

/// Encoded sizes of a run's context, kept for as long as one execution drives the run.
///
/// Every turn needs the size of every entry, to select what it sends and to estimate the prompt.
/// Recorded entries never change and history only grows, so each is measured once.
#[derive(Default)]
pub(crate) struct Sizes {
    prior: Vec<usize>,
    history: Vec<usize>,
}
impl Sizes {
    /// Starts from the sizes acceptance measured for the run's `prior_context`.
    pub(crate) fn accepted(prior: Vec<usize>) -> Self {
        Self {
            prior,
            history: Vec::new(),
        }
    }
    /// Sizes of `prior_context` and `history`, measuring entries recorded since the last call.
    pub(crate) fn of(&mut self, state: &RunState) -> (&[usize], &[usize]) {
        fn extend(sizes: &mut Vec<usize>, entries: &[HistoryEntry]) {
            debug_assert!(sizes.len() <= entries.len(), "recorded history only grows");
            sizes.truncate(entries.len());
            sizes.extend(entries[sizes.len()..].iter().map(encoded_len));
        }
        extend(&mut self.prior, &state.prior_context);
        extend(&mut self.history, &state.history);
        (&self.prior, &self.history)
    }
}

/// The encoded size of a JSON array as entries are added to it.
struct Window {
    max: usize,
    bytes: usize,
    entries: usize,
}
impl Window {
    fn new(max: usize) -> Result<Self> {
        if max < 2 {
            return Err(Error::context("context limit too small"));
        }
        Ok(Self {
            max,
            bytes: 2,
            entries: 0,
        })
    }
    /// Adds an entry of `size` encoded bytes if the array still fits; separators count once per
    /// added entry.
    fn add(&mut self, size: usize) -> bool {
        let next = self
            .bytes
            .saturating_add(size)
            .saturating_add(usize::from(self.entries > 0));
        if next > self.max {
            return false;
        }
        self.bytes = next;
        self.entries += 1;
        true
    }
}

/// Encoded sizes of the entries of the longest suffix whose encoded array fits, oldest first. The
/// newest entry must fit.
pub(crate) fn suffix_sizes(history: &[HistoryEntry], max_bytes: usize) -> Result<Vec<usize>> {
    let mut window = Window::new(max_bytes)?;
    let mut sizes = Vec::new();
    for entry in history.iter().rev() {
        let size = encoded_len(entry);
        if !window.add(size) {
            if sizes.is_empty() {
                return Err(Error::context("newest history group exceeds context limit"));
            }
            break;
        }
        sizes.push(size);
    }
    sizes.reverse();
    Ok(sizes)
}

/// The prior context of a run an agent is about to accept, started with
/// [`Agent::prior_context`](crate::Agent::prior_context). A store offers it the conversation's
/// entries newest first until one is refused, then accepts the run with
/// [`Agent::new_run_from`](crate::Agent::new_run_from). It is the one place acceptance bounds
/// history, so every store retains the same context for the same conversation.
pub struct PriorContext<'a> {
    policy: Option<&'a dyn ContextPolicy>,
    window: Window,
    /// Newest first.
    entries: Vec<HistoryEntry>,
    /// Inputs offered so far: the runs accepted after the next entry's own.
    runs: usize,
    /// Once the latest compaction has been offered, how many of the entries before it are
    /// still to come: it covers everything older.
    kept: Option<usize>,
    full: bool,
}
impl<'a> PriorContext<'a> {
    pub(crate) fn new(policy: Option<&'a dyn ContextPolicy>, max_bytes: usize) -> Self {
        Self {
            policy,
            window: Window {
                max: max_bytes,
                bytes: 2,
                entries: 0,
            },
            entries: Vec::new(),
            runs: 0,
            kept: None,
            full: false,
        }
    }
    /// Offers the conversation's next older entry. Returns whether to offer the one before it:
    /// once an entry does not fit `max_context_bytes`, it and every older entry are refused, so
    /// stop reading. An entry is measured as the run will send it, after the agent's
    /// [`ContextPolicy::prior_result`] has replaced any of its tool results.
    ///
    /// The newest [`HistoryEntry::Compaction`] ends the context: it is retained with the
    /// entries it kept, and everything older is refused, because its summary covers it.
    pub fn push(&mut self, mut entry: HistoryEntry) -> bool {
        if self.full {
            return false;
        }
        match (&entry, &mut self.kept) {
            (_, Some(0)) => {
                self.full = true;
                return false;
            }
            // An earlier compaction among the kept entries is never sent: the newest one's
            // summary carries it forward.
            (HistoryEntry::Compaction { .. }, Some(kept)) => {
                *kept -= 1;
                return true;
            }
            (HistoryEntry::Compaction { kept, .. }, None) => self.kept = Some(*kept as usize),
            (_, Some(kept)) => *kept -= 1,
            (_, None) => {}
        }
        if let (Some(policy), HistoryEntry::Exchange { response, results }) =
            (self.policy, &mut entry)
        {
            for (index, result) in results.iter_mut().enumerate() {
                // The engine records results in call order; any other order is paired by ID.
                let made = |call: &&ToolCall| call.id == result.call_id;
                let call = (response.tools.get(index).filter(made))
                    .or_else(|| response.tools.iter().find(made));
                let replaced = call.and_then(|call| {
                    policy.prior_result(PriorResult::new(call, result, self.runs))
                });
                if let Some(value) = replaced {
                    result.value = value;
                }
            }
        }
        // A run's history starts with its input, so entries older than it are a run further back.
        self.runs += usize::from(matches!(entry, HistoryEntry::Input(_)));
        if self.window.add(encoded_len(&entry)) {
            self.entries.push(entry);
        } else {
            self.full = true;
        }
        !self.full
    }
    /// Whether no entry has been retained.
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    /// The retained entries, oldest first.
    pub(crate) fn into_entries(mut self) -> Vec<HistoryEntry> {
        self.entries.reverse();
        self.entries
    }
}

/// The latest compaction of a run's context, by index into `prior ++ history`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Compacted {
    /// Where the [`HistoryEntry::Compaction`] is.
    pub at: usize,
    /// The first entry it kept. Everything before is covered by its summary.
    pub floor: usize,
}
/// The latest compaction among `prior ++ history`, if there is one.
pub(crate) fn compacted(prior: &[HistoryEntry], history: &[HistoryEntry]) -> Option<Compacted> {
    let latest = |entries: &[HistoryEntry], offset: usize| {
        (entries.iter().enumerate().rev()).find_map(|(index, entry)| match entry {
            HistoryEntry::Compaction { kept, .. } => Some(Compacted {
                at: offset + index,
                floor: (offset + index).saturating_sub(*kept as usize),
            }),
            _ => None,
        })
    };
    latest(history, prior.len()).or_else(|| latest(prior, 0))
}
/// Whether the run always sends the entry at `index` of its own history: its input, its latest
/// exchange, its steering instructions and what its policy pins. A compaction is never one of
/// these; the latest is sent first and the others not at all.
pub(crate) fn pins(
    history: &[HistoryEntry],
    index: usize,
    latest_exchange: Option<usize>,
    pinned: &impl Fn(&HistoryEntry) -> bool,
) -> bool {
    match &history[index] {
        HistoryEntry::Compaction { .. } => false,
        HistoryEntry::Steering { .. } => true,
        entry => index == 0 || Some(index) == latest_exchange || pinned(entry),
    }
}
/// The index of the run's latest exchange in its own history.
pub(crate) fn latest_exchange(history: &[HistoryEntry]) -> Option<usize> {
    history
        .iter()
        .rposition(|entry| matches!(entry, HistoryEntry::Exchange { .. }))
}

/// One turn's history, selected in a single pass and cloned once, as [`ContextPolicy`] describes.
///
/// Pinned: the run's current input (`history[0]`), its latest exchange, its steering
/// instructions, and each entry of the run's own history for which `pinned` holds. Every other entry of `prior ++ history` is
/// optional and is added newest first until the next one does not fit, so optional entries form
/// one contiguous suffix. The result keeps chronological order. `derived` is trimmed to its cap
/// and to the room the pinned entries leave, and the rest of that room bounds optional entries.
///
/// After a compaction its entry is pinned too and sent first, optional entries reach back no
/// further than the first entry it kept, and no other compaction is sent.
pub(crate) fn select_history<'a>(
    prior: &'a [HistoryEntry],
    history: &'a [HistoryEntry],
    (prior_sizes, history_sizes): (&[usize], &[usize]),
    max_bytes: usize,
    derived: &mut Vec<Value>,
    max_derived_bytes: usize,
    pinned: impl Fn(&HistoryEntry) -> bool,
) -> Result<(Vec<&'a HistoryEntry>, usize)> {
    let latest_exchange = latest_exchange(history);
    let is_pinned = |index: usize| pins(history, index, latest_exchange, &pinned);
    let compacted = compacted(prior, history);
    let summary = compacted.map(|compacted| match compacted.at.checked_sub(prior.len()) {
        Some(index) => (&history[index], history_sizes[index]),
        None => (&prior[compacted.at], prior_sizes[compacted.at]),
    });
    let mut window = Window::new(max_bytes)?;
    let too_large = || Error::context("current input and pinned history exceed context limit");
    if let Some((_, size)) = summary
        && !window.add(size)
    {
        return Err(too_large());
    }
    for (index, &size) in history_sizes.iter().enumerate() {
        if is_pinned(index) && !window.add(size) {
            return Err(too_large());
        }
    }
    let derived_bytes = fit_derived(derived, max_derived_bytes, max_bytes - window.bytes);
    window.max -= derived_bytes;
    let floor = compacted.map_or(0, |compacted| compacted.floor);
    let is_compaction = |entry: &HistoryEntry| matches!(entry, HistoryEntry::Compaction { .. });
    // Run history at or after `cut` is kept whole; before it, only pinned entries survive.
    let mut cut = floor.saturating_sub(prior.len());
    let mut prior_start = prior.len();
    'fill: {
        for index in (cut..history.len()).rev() {
            if !is_pinned(index)
                && !is_compaction(&history[index])
                && !window.add(history_sizes[index])
            {
                cut = index + 1;
                break 'fill;
            }
        }
        for index in (floor.min(prior.len())..prior.len()).rev() {
            if !is_compaction(&prior[index]) && !window.add(prior_sizes[index]) {
                break 'fill;
            }
            prior_start = index;
        }
    }
    let mut selected = Vec::with_capacity(window.entries);
    selected.extend(summary.map(|(entry, _)| entry));
    let optional = prior[prior_start..].iter().chain(
        (history.iter().enumerate())
            .filter(|&(index, _)| index >= cut || is_pinned(index))
            .map(|(_, entry)| entry),
    );
    selected.extend(optional.filter(|entry| !is_compaction(entry)));
    Ok((selected, derived_bytes))
}

/// Keeps the items whose array fits `cap`, in order, then drops the lowest-priority items until the
/// array fits `room`. Returns the array's size, zero when no item is kept.
fn fit_derived(items: &mut Vec<Value>, cap: usize, room: usize) -> usize {
    let mut bytes = 2_usize;
    let mut kept = 0_usize;
    items.retain(|item| {
        let next = bytes
            .saturating_add(encoded_len(item))
            .saturating_add(usize::from(kept > 0));
        if next <= cap {
            bytes = next;
            kept += 1;
            true
        } else {
            false
        }
    });
    while bytes > room
        && let Some(item) = items.pop()
    {
        bytes -= encoded_len(&item) + usize::from(!items.is_empty());
    }
    if items.is_empty() { 0 } else { bytes }
}

/// History and derived context for one model turn. Without a policy this is the default context:
/// a bounded suffix of complete exchanges that always holds the current input.
#[tracing::instrument(name = "assemble_context", level = "debug", skip_all)]
pub(crate) async fn assemble<'a>(
    state: &'a RunState,
    sizes: &mut Sizes,
    policy: Option<&(Arc<dyn ContextPolicy>, usize)>,
    cancel: &CancellationToken,
) -> Result<(Vec<&'a HistoryEntry>, Vec<Value>, usize)> {
    let (prior, history, max_bytes) = (
        &state.prior_context,
        &state.history,
        state.limits.max_context_bytes,
    );
    let Some((policy, max_derived_bytes)) = policy else {
        let (history, _) = select_history(
            prior,
            history,
            sizes.of(state),
            max_bytes,
            &mut Vec::new(),
            0,
            |_| false,
        )?;
        return Ok((history, Vec::new(), 0));
    };
    let mut derived = policy
        .prepare(
            ContextRequest {
                run_id: state.id,
                conversation_id: &state.conversation_id,
                input: &state.input,
                max_bytes: *max_derived_bytes,
            },
            cancel.clone(),
        )
        .await?;
    let (history, derived_bytes) = select_history(
        prior,
        history,
        sizes.of(state),
        max_bytes,
        &mut derived,
        *max_derived_bytes,
        |entry| policy.pinned(entry),
    )?;
    Ok((history, derived, derived_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ModelResponse;
    use serde_json::json;

    /// The two-pass selection this module replaced, kept verbatim as an oracle.
    fn previous(
        prior: &[HistoryEntry],
        history: &[HistoryEntry],
        max: usize,
    ) -> Result<Vec<HistoryEntry>> {
        fn len(entry: &HistoryEntry) -> usize {
            serde_json::to_vec(entry).unwrap().len()
        }
        fn suffix(history: &[HistoryEntry], max_bytes: usize) -> Result<Vec<HistoryEntry>> {
            let mut bytes = 2_usize;
            let mut start = history.len();
            for (index, entry) in history.iter().enumerate().rev() {
                let size = len(entry).saturating_add(usize::from(start < history.len()));
                if bytes.saturating_add(size) > max_bytes {
                    if start == history.len() {
                        return Err(Error::context("newest"));
                    }
                    break;
                }
                bytes += size;
                start = index;
            }
            if bytes > max_bytes {
                return Err(Error::context("too small"));
            }
            Ok(history[start..].to_vec())
        }
        let all: Vec<_> = prior.iter().chain(history).cloned().collect();
        let mut selected = suffix(&all, max)?;
        if all.len() - selected.len() > prior.len() {
            let input = history[0].clone();
            selected = suffix(&all, max.saturating_sub(len(&input) + 1))?;
            selected.insert(0, input);
        }
        Ok(selected)
    }

    #[test]
    fn default_selection_matches_the_previous_two_pass_selection() {
        let sizes = [1, 7, 30, 3, 50, 12, 0, 21];
        let mut next = 0;
        let mut entry = |exchange: bool| {
            next += 1;
            let text = "x".repeat(sizes[next % sizes.len()]);
            if exchange {
                HistoryEntry::Exchange {
                    response: ModelResponse::final_output(json!(text)),
                    results: vec![],
                }
            } else {
                HistoryEntry::Input(json!(text))
            }
        };
        let mut cases = 0;
        for prior_len in 0..5 {
            for exchanges in 0..4 {
                let prior: Vec<_> = (0..prior_len).map(|n| entry(n % 2 == 1)).collect();
                let history: Vec<_> = (0..=exchanges).map(|n| entry(n > 0)).collect();
                let total = encoded_len(&prior) + encoded_len(&history);
                let sizes = |entries: &[HistoryEntry]| -> Vec<_> {
                    entries.iter().map(encoded_len).collect()
                };
                let (prior_sizes, history_sizes) = (sizes(&prior), sizes(&history));
                for max in 0..total + 4 {
                    let expected = previous(&prior, &history, max).ok();
                    let actual = select_history(
                        &prior,
                        &history,
                        (&prior_sizes, &history_sizes),
                        max,
                        &mut Vec::new(),
                        0,
                        |_| false,
                    )
                    .ok()
                    .map(|(selected, _)| selected.into_iter().cloned().collect());
                    assert_eq!(
                        actual, expected,
                        "prior {prior_len}, exchanges {exchanges}, max {max}"
                    );
                    cases += 1;
                }
            }
        }
        assert!(cases > 1_000);
    }

    #[test]
    fn fit_derived_matches_removal_oracle() {
        fn oracle(items: &mut Vec<Value>, cap: usize, room: usize) -> usize {
            let mut bytes = 2_usize;
            let mut index = 0;
            while index < items.len() {
                let next = bytes
                    .saturating_add(encoded_len(&items[index]))
                    .saturating_add(usize::from(index > 0));
                if next <= cap {
                    bytes = next;
                    index += 1;
                } else {
                    items.remove(index);
                }
            }
            while bytes > room
                && let Some(item) = items.pop()
            {
                bytes -= encoded_len(&item) + usize::from(!items.is_empty());
            }
            if items.is_empty() { 0 } else { bytes }
        }
        let base: Vec<Value> = [20, 2, 15, 1, 30, 5, 3]
            .into_iter()
            .map(|n| json!("x".repeat(n)))
            .collect();
        for cap in 0..=60 {
            for room in [0, 5, 15, 30, 60] {
                let mut actual = base.clone();
                let mut expected = base.clone();
                let a_bytes = fit_derived(&mut actual, cap, room);
                let e_bytes = oracle(&mut expected, cap, room);
                assert_eq!(
                    (a_bytes, actual),
                    (e_bytes, expected),
                    "cap={cap} room={room}"
                );
            }
        }
    }
}

#[cfg(test)]
thread_local! { static ENCODINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(crate) fn count_encodings(work: impl FnOnce()) -> usize {
    ENCODINGS.with(|count| count.set(0));
    work();
    ENCODINGS.with(std::cell::Cell::get)
}
