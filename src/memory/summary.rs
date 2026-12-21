use super::{
    DERIVED_CONTEXT_VERSION, DerivedContext, DerivedKind, MAX_DERIVED_ITEMS, MAX_SOURCE_BYTES,
    MemorySource, SourceTrust,
};
use crate::{Error, Result};
use std::collections::HashSet;

/// Builds one summary from source snapshots, for [`index_summary`](super::index_summary).
pub trait Summarizer: Send + Sync {
    /// The algorithm and settings, stable across processes. [`MemoryPolicy`](super::MemoryPolicy)
    /// serves only summaries whose producer matches the one it was given.
    fn producer(&self) -> String;
    /// A summary of the approved `sources`, all from one scope.
    fn summarize(&self, sources: &[MemorySource]) -> Result<DerivedContext>;
}

/// A deterministic lead-sentence extractive summary. It takes complete, distinct sentences
/// round-robin across approved sources until its sentence or byte cap is reached, and cites only
/// the sources it took sentences from. It never infers facts, resolves contradictions, or cuts a
/// sentence: one that does not fit is skipped.
pub struct ExtractiveSummarizer {
    max_sentences: usize,
    max_bytes: usize,
}

impl ExtractiveSummarizer {
    /// At most `max_sentences` (1..=128) sentences in at most `max_bytes` (1..=1 MiB) of content.
    pub fn new(max_sentences: usize, max_bytes: usize) -> Result<Self> {
        if max_sentences == 0
            || max_sentences > MAX_DERIVED_ITEMS
            || max_bytes == 0
            || max_bytes > MAX_SOURCE_BYTES
        {
            return Err(Error::config(
                "summary requires 1..=128 sentences and 1..=1048576 content bytes",
            ));
        }
        Ok(Self {
            max_sentences,
            max_bytes,
        })
    }
}

/// Lazily yields trimmed non-empty sentences split at newlines and at `.`, `!` or `?` followed
/// by whitespace or the end of the text, without allocating a vector per source.
struct Sentences<'a> {
    rest: &'a str,
}
impl<'a> Sentences<'a> {
    fn new(text: &'a str) -> Self {
        Self { rest: text }
    }
}
impl<'a> Iterator for Sentences<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.rest.is_empty() {
            let mut split = self.rest.len();
            for (offset, c) in self.rest.char_indices() {
                let end = offset + c.len_utf8();
                if c == '\n'
                    || (matches!(c, '.' | '!' | '?')
                        && self.rest[end..]
                            .chars()
                            .next()
                            .is_none_or(char::is_whitespace))
                {
                    split = end;
                    break;
                }
            }
            let (head, tail) = self.rest.split_at(split);
            self.rest = tail;
            let sentence = head.trim();
            if !sentence.is_empty() {
                return Some(sentence);
            }
        }
        None
    }
}

impl Summarizer for ExtractiveSummarizer {
    fn producer(&self) -> String {
        format!(
            "lead-sentences-v1/{}/{}",
            self.max_sentences, self.max_bytes
        )
    }

    fn summarize(&self, sources: &[MemorySource]) -> Result<DerivedContext> {
        if sources.is_empty() || sources.len() > MAX_DERIVED_ITEMS {
            return Err(Error::input("summary requires 1..=128 source snapshots"));
        }
        let scope = &sources[0].reference.scope;
        if sources
            .iter()
            .any(|source| source.reference.scope != *scope)
        {
            return Err(Error::input("summary cannot cross source scopes"));
        }
        let mut inputs: Vec<_> = sources
            .iter()
            .filter(|source| source.trust == SourceTrust::Approved)
            .map(|source| (source, Sentences::new(&source.text)))
            .collect();
        let mut content = String::new();
        let mut provenance = Vec::new();
        let mut seen = HashSet::new();
        let mut selected = 0;
        loop {
            let mut any = false;
            for (source, sentences) in &mut inputs {
                let Some(sentence) = sentences.next() else {
                    continue;
                };
                any = true;
                let bytes = content
                    .len()
                    .saturating_add(sentence.len())
                    .saturating_add(usize::from(!content.is_empty()));
                if selected == self.max_sentences
                    || bytes > self.max_bytes
                    || !seen.insert(sentence)
                {
                    continue;
                }
                if !content.is_empty() {
                    content.push('\n');
                }
                content.push_str(sentence);
                if !provenance.contains(&source.reference) {
                    provenance.push(source.reference.clone());
                }
                selected += 1;
            }
            if !any || selected == self.max_sentences {
                break;
            }
        }
        if content.is_empty() {
            return Err(Error::input(
                "no approved complete sentence fits the summary",
            ));
        }
        Ok(DerivedContext {
            version: DERIVED_CONTEXT_VERSION,
            kind: DerivedKind::Summary,
            producer: self.producer(),
            content,
            sources: provenance,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::SourceRef;

    fn eager_sentences(text: &str) -> Vec<&str> {
        let mut result = Vec::new();
        let mut start = 0;
        for (offset, c) in text.char_indices() {
            let end = offset + c.len_utf8();
            if c == '\n'
                || (matches!(c, '.' | '!' | '?')
                    && text[end..].chars().next().is_none_or(char::is_whitespace))
            {
                let sentence = text[start..end].trim();
                if !sentence.is_empty() {
                    result.push(sentence);
                }
                start = end;
            }
        }
        if !text[start..].trim().is_empty() {
            result.push(text[start..].trim());
        }
        result
    }

    #[test]
    fn lazy_sentences_match_eager_splitting_and_stop_at_cap() {
        for sample in [
            "",
            "   \n\n  ",
            "The fare is €18.50. Take the train!",
            "Meet Zoë at 09:30? Yes!\nLine two.\r\n日本語! 🦀? Trailing",
            "No punctuation at all",
            "A.B.C. End.",
        ] {
            let lazy: Vec<_> = Sentences::new(sample).collect();
            assert_eq!(lazy, eager_sentences(sample), "sample={sample:?}");
        }
        // A long rejected first sentence is skipped in favor of a shorter second sentence.
        let src = MemorySource {
            reference: SourceRef {
                scope: "s".into(),
                id: "long".into(),
                revision: "1".into(),
            },
            text: format!("{}. Short!", "é".repeat(40)),
            trust: SourceTrust::Approved,
        };
        let summary = ExtractiveSummarizer::new(1, 16)
            .unwrap()
            .summarize(&[src])
            .unwrap();
        assert_eq!(summary.content, "Short!");
    }
}
