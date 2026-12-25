use aho_corasick::AhoCorasick;
use rust_embed::Embed;

pub(crate) mod addresses;
pub(crate) mod company_types;
pub(crate) mod ordinals;
pub(crate) mod stopwords;
pub(crate) mod symbols;

#[derive(Embed)]
#[folder = "./assets/rigour/resources"]
pub(crate) struct Dictionaries;

#[cfg(not(debug_assertions))]
#[derive(Embed)]
#[folder = "./assets/rigour/rust/data"]
pub(crate) struct RigourData;

#[cfg(debug_assertions)]
#[derive(Embed)]
#[folder = "./assets/excerpts/rigour_data"]
pub(crate) struct RigourData;

#[derive(Embed)]
#[folder = "./assets/fingerprints/fingerprints"]
pub(crate) struct Fingerprints;

pub(crate) fn replace<R>(aho: &AhoCorasick, replacements: &[R], haystack: &str) -> String
where
  R: AsRef<str>,
{
  let bytes = haystack.as_bytes();
  let mut out = String::with_capacity(haystack.len());
  let mut cursor = 0;

  for mat in aho.find_iter(haystack) {
    let start_is_boundary = mat.start() == 0 || {
      if let Some(&byte) = bytes.get(mat.start().wrapping_sub(1)) {
        !(byte as char).is_alphanumeric()
      } else {
        true
      }
    };

    let end_is_boundary = mat.end() == haystack.len() || { if let Some(&byte) = bytes.get(mat.end()) { !(byte as char).is_alphanumeric() } else { true } };

    if start_is_boundary && end_is_boundary {
      out.push_str(&haystack[cursor..mat.start()]);
      out.push_str(replacements[mat.pattern().as_usize()].as_ref());

      cursor = mat.end();
    }
  }

  out.push_str(&haystack[cursor..]);
  out
}

pub(crate) fn remove(aho: &AhoCorasick, haystack: &str) -> String {
  let bytes = haystack.as_bytes();
  let mut out = String::with_capacity(haystack.len());
  let mut cursor = 0;

  for mat in aho.find_iter(haystack) {
    let start_is_boundary = mat.start() == 0 || {
      if let Some(&byte) = bytes.get(mat.start().wrapping_sub(1)) {
        !(byte as char).is_alphanumeric()
      } else {
        true
      }
    };

    let end_is_boundary = mat.end() == haystack.len() || { if let Some(&byte) = bytes.get(mat.end()) { !(byte as char).is_alphanumeric() } else { true } };

    if start_is_boundary && end_is_boundary {
      out.push_str(&haystack[cursor..mat.start()]);
      out.push_str("");

      cursor = mat.end();
    }
  }

  out.push_str(&haystack[cursor..]);
  out
}

#[cfg(test)]
mod tests {
  use std::path::Path;

  use crate::matching::replacers::RigourData;

  #[test]
  fn excerpt_rigour_data_exists_upstream() {
    let upstream = Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/rigour/rust/data");

    for path in RigourData::iter() {
      assert!(upstream.join(path.as_ref()).is_file(), "{path} is embedded in debug builds but missing from rigour data");
    }
  }
}
