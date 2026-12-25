//! Port of rigour's address analysis, comparison and fingerprinting.

mod analyze;
mod compare;
mod tagger;

pub(crate) use analyze::fingerprint;
pub(crate) use compare::match_many;
pub(crate) use tagger::ADDRESS_TAGGER;

use crate::matching::{addresses::tagger::TERRITORY_CODES, text::is_dense_script};

/// Whether a fingerprint token is only ever looked up as is, because a typo in it would designate
/// something else.
pub(crate) fn is_exact_token(token: &str) -> bool {
  token.chars().any(char::is_numeric) || TERRITORY_CODES.contains(token) || is_dense_script(token)
}
