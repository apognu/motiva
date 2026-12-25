use std::{
  collections::{HashMap, HashSet},
  sync::{Arc, PoisonError},
};

use ahash::RandomState;
use itertools::Itertools;
use metrics::{counter, histogram};
use opensearch::{SearchParts, cluster::ClusterHealthParts, indices::IndicesGetAliasParts, params::SearchType};
use opentelemetry::global;
use reqwest::StatusCode;

use serde_json::json;
use tokio::sync::RwLock;
use tracing::instrument;
use unicode_normalization::UnicodeNormalization;

use crate::{
  Catalog,
  error::MotivaError,
  index::{
    Candidate, Candidates, EntityHandle, IndexProvider,
    elastic::{EsEntity, EsErrorResponse, EsHealth, EsResponse, config::IndexVersion, queries_v5_6},
  },
  matching::{MatchParams, extractors},
  model::{Entity, ResolveSchemaLevel, SearchEntity},
  prelude::ElasticsearchProvider,
  schemas::SCHEMAS,
  symbols::{
    Symbol, SymbolCategory,
    tagger::{ORG_TAGGER, PERSON_TAGGER},
  },
};

impl IndexProvider for ElasticsearchProvider {
  fn after_init(&self) {
    let state = self.state.read().unwrap_or_else(PoisonError::into_inner);

    if state.ready {
      tracing::info!(version = ?state.index_version, scoped_index = ?state.scoped_index, main_index = self.main_index, "detected yente version and index name");
    } else {
      tracing::warn!(main_index = self.main_index, "index not ready at startup, deferring version detection and catalog initialization");
    }
  }

  fn index_version(&self) -> IndexVersion {
    self.state.read().unwrap_or_else(PoisonError::into_inner).index_version
  }

  fn ready(&self) -> bool {
    self.state.read().unwrap_or_else(PoisonError::into_inner).ready
  }

  async fn refresh(&self) {
    self.refresh_index_state().await;
  }

  /// Whether the Elasticsearch cluster is up and healthy.
  ///
  /// The cluster will only be considered healthy if the index is `green` or `yellow`.
  #[instrument(skip_all)]
  async fn health(&self) -> Result<bool, MotivaError> {
    #[cfg(feature = "aws")]
    // OpenSearch Serverless does not expose the cluster health API, so collections
    // fall back to probing the index's existence. That probe only reads cluster
    // metadata, so a degraded index cannot be detected there.
    if self.serverless {
      return self.index_exists().await;
    }

    let Ok(health) = self
      .es
      .cluster()
      .health(ClusterHealthParts::Index(&[&self.main_index]))
      .send()
      .await
      .inspect_err(|err| tracing::warn!(error = %err, index = self.main_index, "could not reach cluster to check index health"))
    else {
      return Ok(false);
    };

    if health.status_code() != StatusCode::OK {
      tracing::warn!(status = %health.status_code(), index = self.main_index, "cluster health request returned an unexpected status code");
      return Ok(false);
    }

    let Ok(health): Result<EsHealth, _> = health
      .json()
      .await
      .inspect_err(|err| tracing::warn!(error = %err, index = self.main_index, "could not parse cluster health response"))
    else {
      return Ok(false);
    };

    match health.status.as_str() {
      "green" | "yellow" => Ok(true),

      status => {
        tracing::warn!(status, index = self.main_index, "index is not in a healthy state");

        Ok(false)
      }
    }
  }

  /// Search for candidate entities matching input parameters.
  ///
  /// The response body is returned undecoded, see [`Candidates::decode`].
  #[instrument(skip_all)]
  async fn search(&self, catalog: &Arc<RwLock<Catalog>>, entity: &SearchEntity, params: &MatchParams) -> Result<Candidates, MotivaError> {
    if !self.ready() {
      return Err(MotivaError::IndexUnavailable);
    }

    let index_version = self.index_version();
    let index_name = self.index_name(params.index_type);
    let query = build_query(catalog, index_version, &index_name, entity, params).await?;

    tracing::trace!(%query, "running query");

    let response = self
      .es
      .search(SearchParts::Index(&[index_name.as_ref()]))
      .from(0)
      .size(params.candidate_limit(params.match_candidates) as i64)
      .search_type(SearchType::DfsQueryThenFetch)
      .body(query)
      .send()
      .await?;

    if response.status_code() != StatusCode::OK {
      let body: EsErrorResponse = response.json().await?;

      return Err(MotivaError::OtherError(anyhow::anyhow!(body.error.reason)));
    }

    Ok(Candidates(Candidate::Json(response.bytes().await?)))
  }

  /// Get an entity from its ID.
  ///
  /// This will only return the requested entity, without recursing to nested
  /// entities. This has the effect that most links will only be represented
  /// with their IDs, and not their actual data.
  #[instrument(skip_all)]
  async fn get_entity(&self, id: &str) -> Result<EntityHandle, MotivaError> {
    if !self.ready() {
      return Err(MotivaError::IndexUnavailable);
    }

    let query = json!({
      "query": {
          "bool": {
              "should": [
                  { "ids": { "values": [id] } },
                  { "term": { "referents": { "value": id } } }
              ],
              "minimum_should_match": 1
          }
      },
      "sort": [
          { "_score": { "order": "desc" } },
          { "entity_id": { "order": "asc", "unmapped_type": "keyword" } }
      ]
    });

    let response = self.es.search(SearchParts::Index(&[&self.main_index])).from(0).size(1).body(query).send().await?;

    if response.status_code() != StatusCode::OK {
      let body: EsErrorResponse = response.json().await?;

      return Err(MotivaError::OtherError(anyhow::anyhow!(body.error.reason)));
    }

    let body: EsResponse = response.json().await?;

    match body.hits.hits {
      Some(hits) => {
        tracing::trace!(latency = body.took, hits = body.hits.total.value, results = hits.len(), "got response from index");

        if let Some(entity) = hits.into_iter().next() {
          if entity.id != id {
            return Ok(EntityHandle::Referent(entity.id));
          }

          return Ok(EntityHandle::Nominal(Box::new(entity.into())));
        }

        Err(MotivaError::ResourceNotFound)
      }

      None => Err(MotivaError::OtherError(anyhow::anyhow!("invalid response from elasticsearch"))),
    }
  }

  /// Get entities related to an entity.
  #[instrument(skip_all)]
  async fn get_related_entities(&self, root: Option<&String>, values: &[String], negatives: &HashSet<String, RandomState>, limit: usize) -> Result<Vec<Entity>, MotivaError> {
    if !self.ready() {
      return Err(MotivaError::IndexUnavailable);
    }

    let mut shoulds = vec![json!({ "ids": { "values": values } })];

    if let Some(root) = root {
      shoulds.push(json!(
          { "terms": { "entities": [root] } }
      ))
    }

    let query = json!({
      "query": {
        "bool": {
          "must": [
            {
              "bool": {
                "should": shoulds,
                "must_not": { "ids": { "values": negatives } },
                "minimum_should_match": 1
              },
            }
          ],
          "should": [
            { "term": { "schema": { "value": "Sanction", "boost": 1000 } } }
          ]
        }
      }
    });

    let response = self.es.search(SearchParts::Index(&[&self.main_index])).from(0).size(limit as i64).body(query).send().await?;

    if response.status_code() != StatusCode::OK {
      let body: EsErrorResponse = response.json().await?;

      return Err(MotivaError::OtherError(anyhow::anyhow!(body.error.reason)));
    }

    let body = response.json::<serde_json::Value>().await?;

    tracing::trace!(
      latency = body["took"].as_u64(),
      hits = body["hits"]["total"]["value"].as_u64(),
      results = body["hits"]["hits"].as_array().iter().count(),
      "got response from index"
    );

    Ok(
      body["hits"]["hits"]
        .as_array()
        .ok_or(anyhow::anyhow!("invalid response"))?
        .iter()
        .map(|hit| serde_json::from_value::<EsEntity>(hit.clone()).map(Entity::from))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| anyhow::anyhow!(err))?,
    )
  }

  // Unlike the query methods, this is intentionally not gated on `ready()`: it
  // is what catalog build and readiness recovery use to probe the index, so it
  // must keep working while the provider is still not ready.
  async fn list_indices(&self) -> Result<Vec<(String, String)>, MotivaError> {
    let indices: HashMap<String, serde_json::Value> = self.es.indices().get_alias(IndicesGetAliasParts::Name(&[&self.main_index])).send().await?.json().await?;

    Ok(parse_index_dataset_versions(&self.main_index, indices))
  }

  async fn list_field_values(&self, fields: &[&str], query: Option<serde_json::Value>) -> Result<HashMap<String, Vec<String>>, MotivaError> {
    if !self.ready() {
      return Err(MotivaError::IndexUnavailable);
    }

    let mut aggs = HashMap::<String, serde_json::Value>::default();

    for field in fields {
      aggs.insert(
        field.to_string(),
        json!({
            "terms": {
                "field": field,
                "size": 10000
            }
        }),
      );
    }

    let mut body = json!({
      "size": 0,
      "aggs": aggs,
    });

    if let Some(query) = query {
      body.as_object_mut().unwrap().insert("query".to_string(), query);
    }

    let response: EsResponse = self.es.search(SearchParts::Index(&[&self.main_index])).body(&body).send().await?.json().await?;

    Ok(
      response
        .aggregations
        .into_iter()
        .map(|(field, values)| (field, values.buckets.iter().map(|bucket| bucket.key.to_string()).collect()))
        .collect(),
    )
  }
}

impl ElasticsearchProvider {
  #[cfg(feature = "aws")]
  async fn index_exists(&self) -> Result<bool, MotivaError> {
    use opensearch::indices::IndicesExistsParts;

    let Ok(exists) = self
      .es
      .indices()
      .exists(IndicesExistsParts::Index(&[&self.main_index]))
      .send()
      .await
      .inspect_err(|err| tracing::warn!(error = %err, index = self.main_index, "could not reach index to check its health"))
    else {
      return Ok(false);
    };

    if exists.status_code() != StatusCode::OK {
      tracing::warn!(status = %exists.status_code(), index = self.main_index, "index health check returned an unexpected status code");

      return Ok(false);
    }

    Ok(true)
  }
}

/// Decode a search response body into candidate entities.
///
/// This is CPU-bound (and grows with the number of candidates), see [`Candidates::decode`].
pub(crate) fn decode_search_response(body: &[u8]) -> Result<Vec<Entity>, MotivaError> {
  let body: EsResponse = serde_json::from_slice(body).map_err(|err| MotivaError::OtherError(err.into()))?;

  match body.hits.hits {
    Some(hits) => {
      tracing::debug!(latency = body.took, hits = body.hits.total.value, results = hits.len(), "got hits from index");

      counter!("motiva_indexer_matches_total").increment(hits.len() as u64);
      histogram!("motiva_indexer_latency_seconds").record(body.took as f64 / 1000.0);

      global::meter("motiva").u64_histogram("index_hits").build().record(hits.len() as u64, &[]);
      global::meter("motiva").u64_histogram("index_latency").build().record(body.took, &[]);

      Ok(hits.into_iter().map(Entity::from).collect())
    }

    None => Err(MotivaError::OtherError(anyhow::anyhow!("invalid response from elasticsearch"))),
  }
}

fn parse_index_dataset_versions(index_name: &str, indices: HashMap<String, serde_json::Value>) -> Vec<(String, String)> {
  indices
    .keys()
    .cloned()
    .filter_map(|name| {
      if let Some(stripped) = name.strip_prefix(&format!("{index_name}-")) {
        let mut stripped = stripped.split("-");

        match (stripped.next(), stripped.skip(1).join("-")) {
          (Some(name), version) if !version.is_empty() => Some((name.to_string(), version)),
          _ => None,
        }
      } else {
        None
      }
    })
    .collect::<Vec<_>>()
}

async fn build_query(catalog: &Arc<RwLock<Catalog>>, index_version: IndexVersion, index_name: &str, entity: &SearchEntity, params: &MatchParams) -> Result<serde_json::Value, MotivaError> {
  Ok(json!({
      "query": {
          "bool": {
              "filter": build_filters(catalog, entity, params).await?,
              "must": build_musts(index_name, params),
              "should": build_shoulds(index_version, entity, params.name_sample_size)?,
              "must_not": build_must_nots(params),
              "minimum_should_match": 1,
          }
      }
  }))
}

fn build_musts(index_name: &str, params: &MatchParams) -> Vec<serde_json::Value> {
  if params.partition {
    vec![json!({ "prefix": { "_index": format!("{}-{}-", index_name, params.scope) } })]
  } else {
    Default::default()
  }
}

async fn build_filters(catalog: &Arc<RwLock<Catalog>>, entity: &SearchEntity, params: &MatchParams) -> Result<Vec<serde_json::Value>, MotivaError> {
  let mut filters = Vec::<serde_json::Value>::new();

  build_schemas(entity, &mut filters)?;
  build_datasets(catalog, &mut filters, params).await?;
  build_topics(entity, params, &mut filters);
  build_arbitrary_terms(entity, &mut filters);

  if let Some(since) = params.changed_since {
    filters.push(json!({"range": { "last_change": { "gt": since } } }));
  }

  Ok(filters)
}

fn build_must_nots(params: &MatchParams) -> Vec<serde_json::Value> {
  let mut filters = Vec::<serde_json::Value>::new();

  if !params.exclude_schema.is_empty() {
    filters.push(json!({ "terms": { "schema": params.exclude_schema } }));
  }

  if !params.exclude_entity_ids.is_empty() {
    filters.push(json!({ "terms": { "entity_id": params.exclude_entity_ids } }));
    filters.push(json!({ "terms": { "referents": params.exclude_entity_ids } }));
  }

  filters
}

fn build_schemas(entity: &SearchEntity, filters: &mut Vec<serde_json::Value>) -> Result<(), MotivaError> {
  let schemas = entity.schema.matchable_schemas(ResolveSchemaLevel::Root);

  filters.push(json!({ "terms": { "schema": schemas } }));

  Ok(())
}

async fn build_datasets(catalog: &Arc<RwLock<Catalog>>, filters: &mut Vec<serde_json::Value>, params: &MatchParams) -> Result<(), MotivaError> {
  let scope = {
    let guard = catalog.read().await;

    guard
      .loaded_datasets
      .get(&params.scope)
      .ok_or(MotivaError::ScopeNotFound(params.scope.clone()))
      .map(|dataset| match dataset._type.as_deref() {
        Some("collection") => dataset.datasets.clone(),
        _ => vec![dataset.name.clone()],
      })?
  };

  if !params.include_dataset.is_empty() {
    let datasets: Vec<_> = params
      .include_dataset
      .iter()
      .filter(|dataset| scope.contains(*dataset) && !params.exclude_dataset.iter().contains(*dataset))
      .collect();

    filters.push(json!({ "terms": { "datasets": datasets } }));
  } else {
    let datasets: Vec<_> = scope.iter().filter(|dataset| scope.contains(*dataset) && !params.exclude_dataset.iter().contains(*dataset)).collect();

    filters.push(json!({ "terms": { "datasets": datasets } }));
  }

  Ok(())
}

fn build_topics(lhs: &SearchEntity, params: &MatchParams, filters: &mut Vec<serde_json::Value>) {
  if lhs.filters.as_ref().map(|f| f.contains_key("topics")).unwrap_or_default() {
    return;
  }

  if let Some(topics) = &params.topics
    && !topics.is_empty()
  {
    filters.push(json!({ "terms": { "topics": topics } }));
  }
}

fn build_arbitrary_terms(lhs: &SearchEntity, filters: &mut Vec<serde_json::Value>) {
  let Some(ref spec) = lhs.filters else {
    return;
  };

  for (keyword, predicates) in spec {
    for predicate in predicates {
      filters.push(json!({
          "bool": {
              "must": [
                  { "terms": { keyword: predicate } }
              ]
          }
      }))
    }
  }
}

/// Names are identified by their Wikidata ID since yente 5.4, which lost its "Q" before that,
/// while both formats have the same index version.
fn symbol_keys(symbol: &Symbol) -> Vec<String> {
  let mut keys = vec![symbol.to_string()];

  if symbol.category == SymbolCategory::Name
    && let Some(number) = symbol.id.strip_prefix('Q')
  {
    keys.push(format!("{}:{number}", symbol.category));
  }

  keys
}

fn build_shoulds(index_version: IndexVersion, entity: &SearchEntity, sample: usize) -> Result<Vec<serde_json::Value>, MotivaError> {
  if index_version == IndexVersion::V5_6 {
    return queries_v5_6::build_shoulds(entity);
  }

  let mut should = Vec::<serde_json::Value>::new();

  let names = entity.pick_names(sample).iter().map(|s| s.nfc().collect::<String>()).collect::<Vec<_>>();

  for name in &names {
    should.push(json!({
        "match": {
            "names": {
                "query": name,
                "operator": "AND",
                "boost": 3.0,
                "fuzziness": "AUTO",
                "max_expansions": 200,
            }
        }
    }));
  }

  if index_version == IndexVersion::V4 {
    for name in extractors::index_name_keys(names.iter()) {
      add_term(&mut should, "name_keys", &name, 4.0);
    }
    for name in extractors::index_name_parts(names.iter()) {
      add_term(&mut should, "name_parts", &name, 1.0);
    }
    for name in extractors::phonetic_name(names.iter()) {
      add_term(&mut should, "name_phonetic", &name, 0.8);
    }
  }

  if index_version == IndexVersion::V5 {
    for name in &names {
      let symbols = match entity.schema.as_str() {
        "Person" => PERSON_TAGGER.tag_name(name),
        "LegalEntity" | "Organization" | "Company" | "PublicBody" => ORG_TAGGER.tag_name(name),
        _ => vec![(name.to_string(), None)],
      };

      let name_symbols = symbols.into_iter().into_group_map();

      for (name_part, symbols) in &name_symbols {
        let mut boost = if symbols.iter().all(Option::is_none) { 1.0f64 } else { 0.0f64 };
        let mut dis_max: Vec<serde_json::Value> = vec![];

        for symbol in symbols {
          let Some(symbol) = symbol else {
            continue;
          };

          boost = boost.max(symbol.category.boost().unwrap_or_default());
        }
        if boost == 0.0 {
          boost = 1.0;
        }

        for name in extractors::index_name_parts([name_part.to_owned()].iter()) {
          add_term(&mut dis_max, "name_parts", &name, boost);
        }
        for name in extractors::phonetic_name([name_part.to_owned()].iter()) {
          add_term(&mut dis_max, "name_phonetic", &name, boost * 0.5);
        }

        for symbol in HashSet::<_, ahash::RandomState>::from_iter(symbols.iter()) {
          let Some(symbol) = symbol else {
            continue;
          };

          for key in symbol_keys(symbol) {
            add_term(&mut dis_max, "name_symbols", &key, boost * 0.7);
          }
        }

        if dis_max.is_empty() {
          continue;
        }

        should.push(json!({
            "dis_max": {
                "queries": dis_max,
                "tie_breaker": 0.2,
            }
        }));
      }
    }
  }

  let schema = SCHEMAS.get(entity.schema.as_str()).ok_or(anyhow::anyhow!("unknown schema"))?;
  let properties = schema.properties(&SCHEMAS);

  for (property, values) in &entity.properties {
    let Some(prop) = properties.get(property) else {
      continue;
    };

    if property == "name" || !prop.matchable {
      continue;
    }

    enum MatchOperator {
      Term,
      Match,
    }

    use MatchOperator::*;

    let (op, lhs) = match prop._type.as_str() {
      "address" => (Match, "addresses"),
      "country" => (Term, "countries"),
      "date" => (Term, "dates"),
      "identifier" => (Term, "identifiers"),
      "url" => (Term, "urls"),
      _ => continue,
    };

    for value in values {
      match op {
        Match => {
          should.push(json!({
            "match": { lhs: value }
          }));
        }
        Term => {
          should.push(json!({
            "term": {
                lhs: {
                    "value": value,
                    "boost": 1.0
                }
            }
          }));
        }
      }
    }
  }

  Ok(should)
}

fn add_term(queries: &mut Vec<serde_json::Value>, key: &str, name: &str, boost: f64) {
  queries.push(json!({
      "term": {
          key: {
              "value": name,
              "boost": boost,
          }
      }
  }));
}

#[cfg(test)]
mod tests {
  use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
  };

  use serde_json::json;
  use serde_json_assert::{assert_json_contains, assert_json_eq, assert_json_include};
  use tokio::sync::RwLock;

  use crate::{Catalog, catalog::CatalogDataset, index::elastic::config::IndexVersion, model::SearchEntity, prelude::MatchParams};

  fn fake_catalog() -> Arc<RwLock<Catalog>> {
    Arc::new(RwLock::new({
      let mut catalog = Catalog::default();

      catalog.datasets = vec![
        CatalogDataset {
          name: "myscope".to_string(),
          children: vec!["realdataset".to_string()],
          _type: Some("collection".to_string()),
          ..Default::default()
        },
        CatalogDataset {
          name: "realdataset".to_string(),
          ..Default::default()
        },
        CatalogDataset {
          name: "otherscope".to_string(),
          children: vec!["otherdataset".to_string()],
          _type: Some("collection".to_string()),
          ..Default::default()
        },
        CatalogDataset {
          name: "otherdataset".to_string(),
          ..Default::default()
        },
        CatalogDataset {
          name: "baredataset".to_string(),
          ..Default::default()
        },
      ];

      catalog.loaded_datasets = catalog.datasets.iter().map(|dataset| (dataset.name.clone(), dataset.clone())).collect::<HashMap<_, _>>();
      catalog.resolve_relationships(catalog.datasets.clone()).unwrap();
      catalog
    }))
  }

  #[test]
  fn build_schemas() {
    let entity = SearchEntity::builder("Person").properties(&[]).build();
    let mut schemas = Vec::new();

    super::build_schemas(&entity, &mut schemas).unwrap();

    assert_eq!(schemas.len(), 1);
    assert_json_eq!(schemas[0], json!({ "terms": { "schema": ["Person", "LegalEntity"] } }));
  }

  #[test]
  fn build_must_nots() {
    let params = MatchParams {
      exclude_schema: vec!["Person".into(), "Company".into()],
      exclude_entity_ids: vec!["A1".into(), "A2".into()],
      ..Default::default()
    };

    let must_nots = super::build_must_nots(&params);

    assert_json_eq!(
      must_nots,
      json!([
          { "terms": { "schema": ["Person", "Company"] } },
          { "terms": { "entity_id": ["A1", "A2"] } },
          { "terms": { "referents": ["A1", "A2"] } }
      ])
    );

    let must_nots = super::build_must_nots(&MatchParams::default());

    assert_json_eq!(must_nots, json!([]));
  }

  #[tokio::test]
  async fn build_query() {
    let entity = SearchEntity::builder("Person")
      .properties(&[
        ("name", &["Vladimir Putin"]),
        ("birthDate", &["01-01-1010"]),
        ("nationality", &["ru"]),
        ("registrationNumber", &["1234"]),
      ])
      .build();

    let params = MatchParams {
      scope: "myscope".into(),
      ..Default::default()
    };

    super::build_query(&fake_catalog(), IndexVersion::V4, "yente-entities", &entity, &params).await.unwrap();
  }

  #[test]
  fn build_should_v4() {
    let entity = SearchEntity::builder("Person")
      .properties(&[
        ("name", &["Vladimir Putin"]),
        ("birthDate", &["01-01-1010"]),
        ("nationality", &["ru"]),
        ("registrationNumber", &["1234"]),
      ])
      .build();

    let shoulds = super::build_shoulds(IndexVersion::V4, &entity, 5).unwrap();

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "match": { "names": { "boost": 3.0, "fuzziness": "AUTO", "operator": "AND", "query": "Vladimir Putin" } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "term": { "name_keys": { "boost": 4.0, "value": "putinvladimir", } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([ { "term": { "name_parts": { "boost": 1.0, "value": "vladimir" } } }])
    );

    assert_json_contains!(
      container: shoulds,
      contained: json!([{ "term": { "name_parts": { "boost": 1.0, "value": "putin" } } }]),
    );

    assert_json_contains!(
      container: shoulds,
      contained: json!([{ "term": { "name_phonetic": { "boost": 0.8, "value": "FLTMR" } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "term": { "name_phonetic": { "boost": 0.8, "value": "PTN" } } }]),
    );

    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "dates": { "value": "01-01-1010", "boost": 1.0 } } }]));
    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "countries": { "value": "ru", "boost": 1.0 } } }]));
    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "identifiers": { "value": "1234", "boost": 1.0 } } }]));
  }

  #[test]
  fn build_should_v5() {
    let entity = SearchEntity::builder("Person")
      .properties(&[
        ("name", &["Júki Pustyncev Jr. II"]),
        ("firstName", &["Vladimir"]),
        ("lastName", &["Putin"]),
        ("birthDate", &["01-01-1010"]),
        ("nationality", &["ru"]),
        ("registrationNumber", &["1234"]),
      ])
      .build();

    let shoulds = super::build_shoulds(IndexVersion::V5, &entity, 5).unwrap();

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "match": { "names": { "boost": 3.0, "fuzziness": "AUTO", "operator": "AND", "query": "Júki Pustyncev Jr. II" } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "match": { "names": { "boost": 3.0, "fuzziness": "AUTO", "operator": "AND", "query": "Vladimir Putin" } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 1.0, "value": "juki" } } },
                    { "term": { "name_symbols": { "boost": 0.7, "value": "NAME:Q10000058" } } },
                    { "term": { "name_symbols": { "boost": 0.7, "value": "NAME:10000058" } } },
                ]
            }
        }])
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 1.0, "value": "pustyncev" } } },
                    { "term": { "name_phonetic": { "boost": 0.5, "value": "PSTNSF" } } },
                    { "term": { "name_symbols": { "boost": 0.7, "value": "NAME:Q10001488" } } },
                    { "term": { "name_symbols": { "boost": 0.7, "value": "NAME:10001488" } } },
                ]
            }
        }])
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 1.4, "value": "ii" } } },
                    { "term": { "name_symbols": { "boost": 0.9799999999999999, "value": "NUM:2" } } },
                ]
            }
        }])
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 0.8, "value": "jr" } } },
                    { "term": { "name_symbols": { "boost": 0.5599999999999999, "value": "SYMBOL:JR" } } },
                ]
            }
        }])
    );

    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "dates": { "value": "01-01-1010", "boost": 1.0 } } }]));
    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "countries": { "value": "ru", "boost": 1.0 } } }]));
    assert_json_contains!(container: shoulds, contained: json!([{ "term": { "identifiers": { "value": "1234", "boost": 1.0 } } }]));
  }

  #[test]
  fn build_should_v5_org() {
    let entity = SearchEntity::builder("Company").properties(&[("name", &["Coca-Cola France Inc."])]).build();
    let shoulds = super::build_shoulds(IndexVersion::V5, &entity, 5).unwrap();

    assert_json_contains!(
        container: shoulds,
        contained: json!([{ "match": { "names": { "boost": 3.0, "fuzziness": "AUTO", "operator": "AND", "query": "Coca-Cola France Inc." } } }]),
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 1.1, "value": "france" } } },
                    { "term": { "name_phonetic": { "boost": 0.55, "value": "FRNS" } } },
                    { "term": { "name_symbols": { "boost": 0.77, "value": "LOC:fr" } } },
                ]
            }
        }])
    );

    assert_json_contains!(
        container: shoulds,
        contained: json!([{
            "dis_max": {
                "tie_breaker": 0.2,
                "queries": [
                    { "term": { "name_parts": { "boost": 0.7, "value": "inc" } } },
                    { "term": { "name_phonetic": { "boost": 0.35, "value": "INK" } } },
                    { "term": { "name_symbols": { "boost": 0.48999999999999994, "value": "ORGCLS:LLC" } } },
                ]
            }
        }])
    );
  }

  #[tokio::test]
  async fn build_datasets() {
    let catalog = fake_catalog();

    let params = MatchParams {
      scope: "myscope".to_string(),
      include_dataset: vec!["fakedataset".to_string(), "realdataset".to_string(), "otherdataset".to_string()],
      ..Default::default()
    };

    let mut datasets = Vec::new();

    super::build_datasets(&catalog, &mut datasets, &params).await.unwrap();

    assert_eq!(datasets.len(), 1);
    assert_json_eq!(datasets[0], json!({ "terms": { "datasets": ["realdataset"] } }));
  }

  #[tokio::test]
  async fn build_datasets_bare() {
    let catalog = fake_catalog();

    let params = MatchParams {
      scope: "baredataset".to_string(),
      include_dataset: vec!["baredataset".to_string()],
      ..Default::default()
    };

    let mut datasets = Vec::new();

    super::build_datasets(&catalog, &mut datasets, &params).await.unwrap();

    assert_eq!(datasets.len(), 1);
    assert_json_eq!(datasets[0], json!({ "terms": { "datasets": ["baredataset"] } }));
  }

  #[tokio::test]
  async fn build_datasets_rejects_unknown_scope() {
    let catalog = fake_catalog();
    let params = MatchParams {
      scope: "unknown".to_string(),
      ..Default::default()
    };

    let error = super::build_datasets(&catalog, &mut Vec::new(), &params).await.unwrap_err();

    assert!(matches!(error, crate::MotivaError::ScopeNotFound(scope) if scope == "unknown"));
  }

  #[test]
  fn build_topics() {
    let lhs = SearchEntity::builder("Person").properties(&[]).build();
    let mut filters = Vec::new();
    let params = MatchParams {
      topics: Some(vec!["topic1".to_string(), "topic2".to_string()]),
      ..Default::default()
    };

    super::build_topics(&lhs, &params, &mut filters);

    assert_eq!(filters.len(), 1);
    assert_json_eq!(filters[0], json!({ "terms": { "topics": ["topic1", "topic2"] } }));
  }

  #[tokio::test]
  async fn build_filters() {
    let catalog = fake_catalog();
    let entity = SearchEntity::builder("Person").properties(&[]).build();

    let params = MatchParams {
      scope: "myscope".into(),
      changed_since: Some(jiff::Timestamp::UNIX_EPOCH),
      ..Default::default()
    };

    let filters = super::build_filters(&catalog, &entity, &params).await.unwrap();

    assert_json_include!(actual: filters, expected: json!([{}, {}, { "range": { "last_change": { "gt": "1970-01-01T00:00:00Z" } } }]));
  }

  #[test]
  fn add_term() {
    let mut terms = Vec::new();

    super::add_term(&mut terms, "a", "b", 3.0);
    super::add_term(&mut terms, "c", "d", -10.0);

    assert_eq!(terms.len(), 2);
    assert_json_eq!(terms[0], json!({ "term": { "a": { "value": "b", "boost": 3.0 } } }));
    assert_json_eq!(terms[1], json!({ "term": { "c": { "value": "d", "boost": -10.0 } } }));
  }

  #[test]
  fn test_parse_versions() {
    let input = [("dataset1", "20250901000000-abc"), ("dataset2", "20251127104000-xyz")]
      .into_iter()
      .map(|(n, v)| (format!("yente-entities-{n}-any-{v}"), json!({})))
      .collect::<HashMap<String, _>>();

    let versions = super::parse_index_dataset_versions("yente-entities", input);

    assert_eq!(versions.len(), 2);
    assert_eq!(
      HashSet::<(String, String)>::from_iter(versions.into_iter()),
      HashSet::from_iter(vec![("dataset1".to_string(), "20250901000000-abc".to_string()), ("dataset2".to_string(), "20251127104000-xyz".to_string())].into_iter())
    );
  }

  #[tokio::test]
  async fn queries_are_unavailable_when_not_ready() {
    use crate::{
      MotivaError,
      index::{IndexProvider, elastic::IndexState},
      prelude::ElasticsearchProvider,
    };

    let provider = ElasticsearchProvider {
      es: opensearch::OpenSearch::default(),
      index_prefix: "yente".to_string(),
      main_index: "yente-entities".to_string(),
      state: Arc::new(std::sync::RwLock::new(IndexState {
        ready: false,
        index_version: IndexVersion::V4,
        scoped_index: None,
      })),
      #[cfg(feature = "aws")]
      serverless: false,
    };

    let catalog = fake_catalog();
    let entity = SearchEntity::builder("Person").properties(&[("name", &["x"])]).build();
    let negatives = HashSet::<String, ahash::RandomState>::default();

    assert!(matches!(provider.search(&catalog, &entity, &MatchParams::default()).await, Err(MotivaError::IndexUnavailable)));
    assert!(matches!(provider.get_entity("id").await, Err(MotivaError::IndexUnavailable)));
    assert!(matches!(provider.get_related_entities(None, &[], &negatives, 10).await, Err(MotivaError::IndexUnavailable)));
    assert!(matches!(provider.list_field_values(&["schema"], None).await, Err(MotivaError::IndexUnavailable)));
  }
}
