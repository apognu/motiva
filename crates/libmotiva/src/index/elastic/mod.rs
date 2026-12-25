pub(crate) mod builder;
pub(crate) mod config;
mod derived;
pub(crate) mod queries;
mod queries_v5_6;
pub(crate) mod scoped;

use std::{
  borrow::Cow,
  collections::HashMap,
  fmt::Debug,
  sync::{Arc, PoisonError, RwLock},
};

use ahash::RandomState;
use jiff::civil::DateTime;
use opensearch::OpenSearch;
use serde::{Deserialize, Serialize};

use crate::{
  index::elastic::config::IndexVersion,
  matching::IndexType,
  model::{Entity, Properties, Schema},
  schemas::SCHEMAS,
};

const DEFAULT_INDEX_PREFIX: &str = "yente";
const SCOPED_INDEX_SUFFIX: &str = "motiva-scoped-entities";

#[derive(Clone, Debug)]
pub(crate) struct IndexState {
  pub(crate) ready: bool,
  pub(crate) index_version: IndexVersion,
  pub(crate) scoped_index: Option<ScopedIndex>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ScopedIndex {
  pub(crate) name: String,
  /// Differs from the main index's when that one was upgraded since the scoped index was built.
  pub(crate) version: IndexVersion,
}

/// Main index provider using Elasticsearch
#[derive(Clone)]
pub struct ElasticsearchProvider {
  pub es: OpenSearch,
  pub(crate) index_prefix: String,
  pub(crate) main_index: String,
  pub(crate) state: Arc<RwLock<IndexState>>,
  #[cfg(feature = "aws")]
  pub(crate) serverless: bool,
}

impl ElasticsearchProvider {
  #[inline]
  pub fn index_name(&self, kind: IndexType) -> Cow<'_, str> {
    self.resolve_index(kind).0
  }

  /// Name of the index to search, along with the version its queries must be built for.
  pub(crate) fn resolve_index(&self, kind: IndexType) -> (Cow<'_, str>, IndexVersion) {
    let state = self.state.read().unwrap_or_else(PoisonError::into_inner);

    match (kind, &state.scoped_index) {
      (IndexType::Scoped, Some(scoped)) => (Cow::Owned(scoped.name.clone()), scoped.version),
      _ => (Cow::Borrowed(&self.main_index), state.index_version),
    }
  }

  /// Whether the cluster is an OpenSearch Serverless collection.
  #[inline]
  pub(crate) fn is_serverless(&self) -> bool {
    #[cfg(feature = "aws")]
    return self.serverless;

    #[cfg(not(feature = "aws"))]
    false
  }
}

#[derive(Deserialize)]
struct EsHealth {
  status: String,
}

#[derive(Deserialize)]
struct EsErrorResponse {
  error: EsError,
}

#[derive(Deserialize)]
struct EsResponse {
  #[serde(default)]
  hits: EsResults,
  #[serde(default)]
  aggregations: HashMap<String, Aggregation>,
  #[serde(default)]
  took: u64,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct EsError {
  #[serde(rename = "type")]
  type_: String,
  reason: String,
}

#[derive(Default, Deserialize)]
struct EsResults {
  hits: Option<Vec<EsEntity>>,
  total: EsCounts,
}

#[derive(Default, Deserialize)]
struct EsCounts {
  value: u64,
}

#[derive(Deserialize)]
struct Aggregation {
  buckets: Vec<AggregationBucket>,
}

#[derive(Deserialize)]
struct AggregationBucket {
  key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct EsEntity {
  #[serde(rename(deserialize = "_id"))]
  pub id: String,
  pub _source: EsEntitySource,
}

impl From<EsEntity> for Entity {
  fn from(entity: EsEntity) -> Self {
    let caption = entity.caption().to_string();

    Self {
      id: entity.id,
      caption,
      schema: entity._source.schema,
      datasets: entity._source.datasets,
      referents: entity._source.referents,
      target: entity._source.target,
      first_seen: entity._source.first_seen,
      last_seen: entity._source.last_seen,
      last_change: entity._source.last_change,
      properties: Properties {
        strings: entity._source.properties,
        ..Default::default()
      },
      ..Default::default()
    }
  }
}

impl EsEntity {
  pub fn caption(&self) -> &str {
    if !self._source.caption.is_empty() {
      return &self._source.caption;
    }

    match SCHEMAS.get(self._source.schema.as_str()) {
      Some(schema) => {
        for prop in &schema.caption {
          if let Some(values) = self._source.properties.get(prop)
            && let Some(first) = values.first()
          {
            // TODO: heuristic to pick the "best" name for Things.
            return first;
          }
        }

        &self._source.caption
      }

      None => &self._source.caption,
    }
  }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct EsEntitySource {
  pub caption: String,
  pub schema: Schema,
  pub datasets: Vec<String>,
  pub referents: Vec<String>,
  #[serde(default)]
  pub target: bool,
  pub first_seen: Option<DateTime>,
  pub last_seen: Option<DateTime>,
  pub last_change: Option<DateTime>,
  pub properties: HashMap<String, Vec<String>, RandomState>,
}

#[cfg(test)]
mod tests {
  use std::collections::HashMap;

  use opensearch::OpenSearch;

  use crate::{
    ElasticsearchProvider,
    index::elastic::{EsEntity, EsEntitySource, config::IndexVersion},
    matching::IndexType,
    model::{Entity, HasProperties, Schema},
  };

  fn build_entity() -> EsEntity {
    EsEntity {
      id: "id".to_string(),
      _source: EsEntitySource {
        schema: Schema::from("Person"),
        caption: "The Caption".to_string(),
        referents: vec!["ref1".to_string()],
        datasets: vec!["ds1".to_string()],
        target: false,
        last_change: None,
        first_seen: None,
        last_seen: None,
        properties: {
          let mut props = HashMap::default();

          props.insert("name".to_string(), vec!["The Name".to_string()]);
          props
        },
      },
    }
  }

  #[test]
  fn build_index_name() {
    use std::sync::{Arc, RwLock};

    use crate::index::elastic::{IndexState, ScopedIndex};

    let p = ElasticsearchProvider {
      es: OpenSearch::default(),
      index_prefix: "myprefix".to_string(),
      main_index: "myprefix-entities".to_string(),
      state: Arc::new(RwLock::new(IndexState {
        ready: true,
        index_version: IndexVersion::V5_6,
        scoped_index: None,
      })),
      #[cfg(feature = "aws")]
      serverless: false,
    };

    assert_eq!(p.index_name(IndexType::Main), "myprefix-entities");
    assert_eq!(p.index_name(IndexType::Scoped), "myprefix-entities");

    p.state.write().unwrap().scoped_index = Some(ScopedIndex {
      name: "myprefix-motiva-scoped-entities".to_string(),
      version: IndexVersion::V5,
    });

    assert_eq!(p.index_name(IndexType::Main), "myprefix-entities");
    assert_eq!(p.index_name(IndexType::Scoped), "myprefix-motiva-scoped-entities");

    assert_eq!(p.resolve_index(IndexType::Main).1, IndexVersion::V5_6);
    assert_eq!(p.resolve_index(IndexType::Scoped).1, IndexVersion::V5);
  }

  #[test]
  fn get_caption() {
    let mut entity = build_entity();

    assert_eq!(entity.caption(), "The Caption");

    entity._source.caption = String::new();

    assert_eq!(entity.caption(), "The Name");

    entity._source.properties.remove("name");
    entity._source.properties.insert("email".to_string(), vec!["bob@example.com".to_string()]);

    assert_eq!(entity.caption(), "bob@example.com");

    entity._source.properties.insert("lastName".to_string(), vec!["The Builder".to_string()]);

    assert_eq!(entity.caption(), "The Builder");
  }

  #[test]
  fn es_doc_to_entity() {
    let entity: Entity = build_entity().into();

    assert_eq!(entity.id, "id");
    assert!(entity.props(&["name"]).contains(&"The Name".to_string()));
  }
}
