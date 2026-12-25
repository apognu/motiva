use std::{collections::BTreeSet, env, path::PathBuf};

use anyhow::Context;
use pyo3::{prelude::*, types::IntoPyDict};

use crate::{
  matching::{Algorithm, names::NameKind},
  model::{Entity, Schema, SearchEntity},
};

impl<'py> IntoPyObject<'py> for Schema {
  type Target = PyAny;
  type Output = Bound<'py, Self::Target>;
  type Error = PyErr;

  fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
    py.import("followthemoney.model")?
      .getattr("Model")?
      .call1((&PathBuf::new().join(env::var("PYTHONPATH").unwrap()).join("followthemoney/schema").display().to_string(),))?
      .getattr("get")?
      .call1((self.as_str(),))
  }
}

impl Algorithm {
  pub(crate) fn as_nomenklatura(&self) -> &'static str {
    match self {
      Algorithm::NameBased => "NameMatcher",
      Algorithm::NameQualified => "NameQualifiedMatcher",
      Algorithm::MarbleV0 => "MarbleV0",
      Algorithm::LogicV1 | Algorithm::Best => "LogicV1",
    }
  }
}

#[derive(Clone, FromPyObject)]
struct PyMatchingResult {
  pub score: f64,
}

pub(crate) struct MatchResults(pub Vec<(Entity, f64)>);

impl IntoIterator for MatchResults {
  type Item = (Entity, f64);
  type IntoIter = std::vec::IntoIter<Self::Item>;

  fn into_iter(self) -> Self::IntoIter {
    self.0.into_iter()
  }
}

/// duckdb (pulled by nomenklatura) frees its default connection when a module capsule is dropped,
/// which normally happens during interpreter finalization. Since pyo3 never finalizes, the
/// connection would be destroyed by C++ static destructors at exit, without the GIL, and segfault.
/// Dropping the capsule while attached frees it safely.
fn drop_duckdb_default_connection(py: Python) -> PyResult<()> {
  for name in ["duckdb", "_duckdb"] {
    let module = py.import(name)?;

    if module.hasattr("_clean_default_connection")? {
      module.delattr("_clean_default_connection")?;
    }
  }

  Ok(())
}

pub(crate) fn nomenklatura_score(matcher: Algorithm, query: &SearchEntity, hits: Vec<Entity>) -> anyhow::Result<MatchResults> {
  let result = Python::attach::<_, PyResult<MatchResults>>(|py| {
    let ftm = py.import("followthemoney.proxy")?;
    let matching = py.import("nomenklatura.matching")?;

    drop_duckdb_default_connection(py)?;

    let query = {
      let data = vec![("properties", query.properties.clone())].into_py_dict(py)?;
      ftm.getattr("EntityProxy")?.call1((query.schema.clone(), data))?
    };

    let mut scores: Vec<(Entity, f64)> = Vec::with_capacity(hits.len());

    for hit in hits {
      let entity = {
        let data = vec![("properties", hit.properties.strings.clone())].into_py_dict(py)?;
        ftm.getattr("EntityProxy")?.call1((hit.schema.clone(), data))?
      };

      let config = py.import("nomenklatura.matching.types")?.getattr("ScoringConfig")?.getattr("defaults")?.call0()?;

      let matcher = matching.getattr(matcher.as_nomenklatura())?.getattr("compare")?;
      let score: PyMatchingResult = matcher.call1((&query, entity, config))?.extract()?;

      scores.push((hit, score.score));
    }

    Ok(MatchResults(scores))
  });

  result.context("could not compute score")
}

pub(crate) fn nomenklatura_comparer(path: &str, function: &str, query: &SearchEntity, entity: &Entity) -> anyhow::Result<f64> {
  let result = Python::attach::<_, PyResult<f64>>(|py| {
    let ftm = py.import("followthemoney.proxy")?;

    let query = {
      let data = vec![("properties", query.properties.clone())].into_py_dict(py)?;
      ftm.getattr("EntityProxy")?.call1((query.schema.clone(), data))?
    };

    let entity = {
      let data = vec![("properties", entity.properties.strings.clone())].into_py_dict(py)?;
      ftm.getattr("EntityProxy")?.call1((entity.schema.clone(), data))?
    };

    let inspect = py.import("inspect")?.getattr("signature")?;
    let matcher = py.import(format!("nomenklatura.matching.{path}"))?.getattr(function)?;

    drop_duckdb_default_connection(py)?;

    let score: f64 = match inspect.call1((matcher.clone(),))?.getattr("parameters")?.len()? {
      2 => matcher.call1((&query, entity))?.extract()?,
      3 => {
        let config = py.import("nomenklatura.matching.types")?.getattr("ScoringConfig")?.getattr("defaults")?.call0()?;

        matcher.call1((&query, entity, config))?.getattr("score")?.extract()?
      }

      _ => panic!("unexpected comparer method type"),
    };

    Ok(score)
  });

  result.context("could not compute score")
}

pub(crate) fn nomenklatura_str_list(path: &str, function: &str, query: &[&str], entity: &[&str]) -> anyhow::Result<f64> {
  let result = Python::attach::<_, PyResult<f64>>(|py| {
    let matcher = py.import(format!("nomenklatura.matching.{path}"))?.getattr(function)?;

    drop_duckdb_default_connection(py)?;

    let score = matcher.call1((query, entity))?.extract()?;

    Ok(score)
  });

  result.context("could not compute score")
}

pub(crate) fn rigour_maybe_ascii(inputs: &[String]) -> anyhow::Result<Vec<String>> {
  let result = Python::attach::<_, PyResult<Vec<String>>>(|py| {
    let maybe_ascii = py.import("rigour.text.translit")?.getattr("maybe_ascii")?;

    inputs.iter().map(|input| maybe_ascii.call1((input,))?.extract()).collect()
  });

  result.context("could not transliterate")
}

/// Returns the comparable form of every part of a name, with the symbols attached to it.
pub(crate) fn rigour_analyze_name(kind: NameKind, name: &str) -> anyhow::Result<Vec<(String, BTreeSet<String>)>> {
  let result = Python::attach::<_, PyResult<Vec<(String, BTreeSet<String>)>>>(|py| {
    let names = py.import("rigour.names")?;

    let tag = names.getattr("NameTypeTag")?.getattr(match kind {
      NameKind::Person => "PER",
      NameKind::Organization => "ORG",
      NameKind::Entity => "ENT",
      NameKind::Object => "OBJ",
      NameKind::Unknown => "UNK",
    })?;

    let kwargs = [("consolidate", false)].into_py_dict(py)?;
    let analyzed = names.getattr("analyze_names")?.call((tag, vec![name]), Some(&kwargs))?.try_iter()?.next().expect("no analyzed name")?;

    let mut parts = analyzed
      .getattr("parts")?
      .try_iter()?
      .map(|part| Ok((part?.getattr("comparable")?.extract()?, BTreeSet::new())))
      .collect::<PyResult<Vec<(String, BTreeSet<String>)>>>()?;

    for span in analyzed.getattr("spans")?.try_iter()? {
      let span = span?;
      let symbol = span.getattr("symbol")?;
      let key = format!("{}:{}", symbol.getattr("category")?.getattr("value")?.extract::<String>()?, symbol.getattr("id")?.str()?);

      for part in span.getattr("parts")?.try_iter()? {
        parts[part?.getattr("index")?.extract::<usize>()?].1.insert(key.clone());
      }
    }

    Ok(parts)
  });

  result.context("could not analyze name")
}
