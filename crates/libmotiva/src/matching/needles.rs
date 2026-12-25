use aho_corasick::{AhoCorasick, MatchKind};

/// Looks up many phrases at once in normalized text, each carrying a payload.
pub(crate) struct Needles<T> {
  automaton: AhoCorasick,
  payloads: Vec<T>,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Match<'t, T> {
  pub(crate) start: usize,
  pub(crate) end: usize,
  pub(crate) payload: &'t T,
}

impl<T> Needles<T> {
  pub(crate) fn new(entries: impl IntoIterator<Item = (String, T)>) -> Self {
    let (phrases, payloads): (Vec<_>, Vec<_>) = entries.into_iter().filter(|(phrase, _)| !phrase.is_empty()).unzip();
    let automaton = AhoCorasick::builder().match_kind(MatchKind::Standard).build(&phrases).expect("could not build phrase automaton");

    Needles { automaton, payloads }
  }

  #[cfg(test)]
  pub(crate) fn len(&self) -> usize {
    self.payloads.len()
  }

  /// Finds every phrase delimited by word boundaries, including overlapping ones.
  pub(crate) fn find_overlapping(&self, text: &str) -> impl Iterator<Item = Match<'_, T>> {
    self
      .automaton
      .find_overlapping_iter(text)
      .filter(|candidate| is_word_boundary(text, candidate.start(), candidate.end()))
      .map(|candidate| Match {
        start: candidate.start(),
        end: candidate.end(),
        payload: &self.payloads[candidate.pattern().as_usize()],
      })
  }

  /// Finds the leftmost-longest, non-overlapping phrases delimited by word boundaries.
  ///
  /// Overlapping candidates are needed because the longest match at a position might fail the
  /// boundary check while a shorter one passes.
  pub(crate) fn find(&self, text: &str) -> Vec<Match<'_, T>> {
    let mut candidates = self.find_overlapping(text).collect::<Vec<_>>();

    candidates.sort_by(|lhs, rhs| lhs.start.cmp(&rhs.start).then(rhs.end.cmp(&lhs.end)));

    let mut last_end = 0;

    candidates.retain(|candidate| {
      let kept = candidate.start >= last_end;

      if kept {
        last_end = candidate.end;
      }

      kept
    });

    candidates
  }
}

fn is_word_boundary(text: &str, start: usize, end: usize) -> bool {
  let is_word = |ch: char| ch.is_alphanumeric() || ch == '_';

  !text[..start].chars().next_back().is_some_and(is_word) && !text[end..].chars().next().is_some_and(is_word)
}

#[cfg(test)]
mod tests {
  use super::Needles;

  fn needles() -> Needles<u32> {
    Needles::new([("public limited".to_string(), 1), ("public limited co.".to_string(), 2), ("limited".to_string(), 3), (String::new(), 4)])
  }

  #[test]
  fn find() {
    let find = |text: &str| needles().find(text).iter().map(|m| *m.payload).collect::<Vec<_>>();

    assert_eq!(find("a public limited co."), vec![2]);
    assert_eq!(find("public limited co.foo"), vec![1]);
    assert_eq!(find("unlimited"), Vec::<u32>::new());
  }

  #[test]
  fn find_overlapping() {
    let mut payloads = needles().find_overlapping("public limited").map(|m| *m.payload).collect::<Vec<_>>();
    payloads.sort();

    assert_eq!(payloads, vec![1, 3]);
  }
}
