use std::{collections::BTreeSet, fmt::Display, sync::PoisonError};

use ahash::HashMap;
use opensearch::indices::IndicesGetAliasParts;
use reqwest::StatusCode;

use crate::{ElasticsearchProvider, EsAuthMethod, EsTlsVerification, MotivaError, index::IndexProvider};

#[derive(Default)]
pub struct EsOptions<'o> {
  pub auth: EsAuthMethod,
  pub tls: &'o EsTlsVerification,
  pub index_name: Option<String>,
}

/// Index format, derived from yente's `INDEX_VERSION`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub enum IndexVersion {
  V4,
  V5,
  V5_6,
}

impl IndexVersion {
  const FIRST_V5_INDEX_VERSION: u16 = 16;
  const FIRST_V5_6_INDEX_VERSION: u16 = 21;

  pub(crate) fn from_index_version(version: u16) -> IndexVersion {
    match version {
      ..Self::FIRST_V5_INDEX_VERSION => IndexVersion::V4,
      Self::FIRST_V5_INDEX_VERSION..Self::FIRST_V5_6_INDEX_VERSION => IndexVersion::V5,
      _ => IndexVersion::V5_6,
    }
  }
}

impl Display for IndexVersion {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(
      f,
      "{}",
      match self {
        IndexVersion::V4 => "v4",
        IndexVersion::V5 => "v5",
        IndexVersion::V5_6 => "v5.6",
      }
    )
  }
}

impl ElasticsearchProvider {
  pub(crate) async fn refresh_index_state(&self) {
    let (ready, version, scoped_index) = if self.health().await.unwrap_or(false) {
      match self.detect_index_version().await {
        Ok(version) => {
          let scoped_index = self.detect_scoped_index(version).await;

          (true, version, scoped_index)
        }

        Err(err) => {
          tracing::warn!(error = err.to_string(), index = self.main_index, "index is not ready");

          (false, self.index_version(), None)
        }
      }
    } else {
      tracing::warn!(index = self.main_index, "index is not healthy");

      (false, self.index_version(), None)
    };

    {
      let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);

      let recovered = ready && !state.ready;

      state.ready = ready;
      state.index_version = version;
      state.scoped_index = scoped_index;

      if recovered {
        tracing::info!(version = %version, index = self.main_index, "index is now ready");
      }
    }
  }

  pub(crate) async fn detect_index_version(&self) -> Result<IndexVersion, MotivaError> {
    let aliases = self
      .es
      .indices()
      .get_alias(IndicesGetAliasParts::Name(&[&self.main_index]))
      .send()
      .await
      .inspect_err(|err| tracing::warn!(error = %err, index = self.main_index, "could not fetch index aliases"))?;

    if aliases.status_code() != StatusCode::OK {
      tracing::warn!(status = %aliases.status_code(), index = self.main_index, "index alias request returned an unexpected status code");

      Err(MotivaError::MissingIndex(self.main_index.to_string()))?
    }

    let aliases: HashMap<String, serde_json::Value> = aliases
      .json()
      .await
      .inspect_err(|err| tracing::warn!(error = %err, index = self.main_index, "could not parse index alias response"))?;

    let Some(version) = oldest_index_version(&self.main_index, aliases.keys()) else {
      tracing::warn!(index = self.main_index, "could not find a backing index with a recognizable version");

      return Err(MotivaError::OtherError(anyhow::anyhow!("index {} has no backing index with a recognizable version", self.main_index)));
    };

    tracing::info!(%version, "detected indexed version");

    Ok(version)
  }
}

/// Version that every one of those backing indices can be queried with.
pub(super) fn oldest_index_version<'n>(alias: &str, names: impl IntoIterator<Item = &'n String>) -> Option<IndexVersion> {
  let versions = names.into_iter().filter_map(|name| parse_index_version(alias, name)).collect::<BTreeSet<_>>();

  if versions.len() > 1 {
    tracing::warn!(index = alias, ?versions, "backing indices have heterogeneous versions, using the oldest");
  }

  versions.first().copied().map(IndexVersion::from_index_version)
}

/// Extract yente's `INDEX_VERSION` from a backing index name.
///
/// Backing indices are named `{alias}-{dataset}-{system_version}-{dataset_version}`,
/// where the system version starts with the three-digit index version.
fn parse_index_version(alias: &str, name: &str) -> Option<u16> {
  let system_version = name.strip_prefix(alias)?.strip_prefix('-')?.split('-').nth(1)?;

  system_version.get(..3)?.parse().ok()
}

#[cfg(test)]
mod tests {
  use opensearch::{
    OpenSearch,
    http::{
      Url,
      transport::{SingleNodeConnectionPool, TransportBuilder},
    },
  };
  use serde_json::json;
  use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
  };

  use super::IndexVersion;
  use crate::{ElasticsearchProvider, MotivaError, index::IndexProvider};

  #[test]
  fn index_version_display() {
    assert_eq!(IndexVersion::V4.to_string(), "v4");
    assert_eq!(IndexVersion::V5.to_string(), "v5");
    assert_eq!(IndexVersion::V5_6.to_string(), "v5.6");
  }

  #[test]
  fn index_version_from_index_version() {
    assert_eq!(IndexVersion::from_index_version(9), IndexVersion::V4);
    assert_eq!(IndexVersion::from_index_version(14), IndexVersion::V4);
    assert_eq!(IndexVersion::from_index_version(16), IndexVersion::V5);
    assert_eq!(IndexVersion::from_index_version(20), IndexVersion::V5);
    assert_eq!(IndexVersion::from_index_version(21), IndexVersion::V5_6);
    assert_eq!(IndexVersion::from_index_version(42), IndexVersion::V5_6);
  }

  #[test]
  fn parse_index_version() {
    use super::parse_index_version;

    assert_eq!(parse_index_version("yente-entities", "yente-entities-default-021a041200-20261225065443-ezf"), Some(21));
    assert_eq!(parse_index_version("yente-entities", "yente-entities-sanctions-016-20250901000000"), Some(16));
    assert_eq!(parse_index_version("yente-entities", "yente-entities-default-014004011-20240101-abc"), Some(14));

    assert_eq!(parse_index_version("yente-entities", "yente-entities-default"), None);
    assert_eq!(parse_index_version("yente-entities", "yente-entities-default-ab1-20250901"), None);
    assert_eq!(parse_index_version("yente-entities", "yente-entitiesfoo-default-021-20250901"), None);
    assert_eq!(parse_index_version("yente-entities", "other-entities-default-021-20250901"), None);
  }

  fn provider(server: &MockServer) -> ElasticsearchProvider {
    use std::sync::{Arc, RwLock};

    use crate::index::elastic::IndexState;

    let url = Url::parse(&server.uri()).unwrap();
    let transport = TransportBuilder::new(SingleNodeConnectionPool::new(url)).build().unwrap();

    ElasticsearchProvider {
      es: OpenSearch::new(transport),
      index_prefix: "yente".to_string(),
      main_index: "yente-entities".to_string(),
      state: Arc::new(RwLock::new(IndexState {
        ready: false,
        index_version: IndexVersion::V4,
        scoped_index: None,
      })),
      #[cfg(feature = "aws")]
      serverless: false,
    }
  }

  async fn mount_aliases(server: &MockServer, indices: &[&str]) {
    let body = indices
      .iter()
      .map(|index| (index.to_string(), json!({ "aliases": { "yente-entities": {} } })))
      .collect::<serde_json::Map<_, _>>();

    Mock::given(method("GET"))
      .and(path("/_alias/yente-entities"))
      .respond_with(ResponseTemplate::new(200).set_body_json(body))
      .mount(server)
      .await;
  }

  async fn detect_with_indices(indices: &[&str]) -> Result<IndexVersion, MotivaError> {
    let server = MockServer::start().await;

    mount_aliases(&server, indices).await;

    provider(&server).detect_index_version().await
  }

  #[tokio::test]
  async fn detect_index_version_v5_6() {
    let version = detect_with_indices(&["yente-entities-default-021a041200-20261225065443-ezf"]).await.unwrap();

    assert_eq!(version, IndexVersion::V5_6);
  }

  #[tokio::test]
  async fn detect_index_version_v5() {
    let version = detect_with_indices(&["yente-entities-default-016a040800-20250901000000-abc"]).await.unwrap();

    assert_eq!(version, IndexVersion::V5);
  }

  #[tokio::test]
  async fn detect_index_version_v4() {
    let version = detect_with_indices(&["yente-entities-default-014004011-20240101000000-abc"]).await.unwrap();

    assert_eq!(version, IndexVersion::V4);
  }

  #[tokio::test]
  async fn detect_index_version_heterogeneous_uses_oldest() {
    let version = detect_with_indices(&["yente-entities-sanctions-021a041200-20261225065443-ezf", "yente-entities-peps-016a040800-20250901000000-abc"])
      .await
      .unwrap();

    assert_eq!(version, IndexVersion::V5);
  }

  #[tokio::test]
  async fn detect_index_version_unrecognized() {
    assert!(detect_with_indices(&["yente-entities-default"]).await.is_err());
    assert!(detect_with_indices(&[]).await.is_err());
  }

  #[tokio::test]
  async fn detect_index_version_missing_index() {
    let server = MockServer::start().await;

    Mock::given(method("GET")).respond_with(ResponseTemplate::new(404)).mount(&server).await;

    let error = provider(&server).detect_index_version().await.unwrap_err();

    assert!(matches!(error, MotivaError::MissingIndex(_)));
  }

  #[tokio::test]
  async fn refresh_index_state_ready() {
    let server = MockServer::start().await;

    mount_aliases(&server, &["yente-entities-default-014004011-20240101000000-abc"]).await;

    Mock::given(method("GET"))
      .and(path("/_cluster/health/yente-entities"))
      .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "status": "yellow" })))
      .mount(&server)
      .await;

    let provider = provider(&server);
    provider.refresh_index_state().await;

    assert!(provider.ready());
    assert_eq!(provider.index_version(), IndexVersion::V4);
    assert_eq!(provider.state.read().unwrap().scoped_index, None);
  }

  /// Version detected for a scoped index holding this metadata, next to a 5.6 main index.
  async fn scoped_version(meta: serde_json::Value) -> IndexVersion {
    let server = MockServer::start().await;

    mount_aliases(&server, &["yente-entities-default-021a041200-20261225065443-ezf"]).await;

    Mock::given(method("GET"))
      .and(path("/_cluster/health/yente-entities"))
      .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "status": "green" })))
      .mount(&server)
      .await;

    Mock::given(method("GET"))
      .and(path("/yente-motiva-scoped-entities/_mapping"))
      .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "motiva-abcdefgh": { "mappings": { "_meta": { "motiva": meta } } } })))
      .mount(&server)
      .await;

    let provider = provider(&server);
    provider.refresh_index_state().await;

    assert!(provider.ready());
    assert_eq!(provider.index_version(), IndexVersion::V5_6);

    let scoped_index = provider.state.read().unwrap().scoped_index.clone().unwrap();

    assert_eq!(scoped_index.name, "yente-motiva-scoped-entities");

    scoped_index.version
  }

  #[tokio::test]
  async fn refresh_index_state_ready_with_scoped_index() {
    let meta = |format: u32, sources: &[&str]| json!({ "format": format, "sources": sources, "query": "{}", "excludes": [], "skip_sources": [] });

    let v5 = "yente-entities-default-016a040800-20250901000000-abc";
    let v5_6 = "yente-entities-peps-021a041200-20261225065443-ezf";

    assert_eq!(scoped_version(meta(1, &[v5_6])).await, IndexVersion::V5_6);
    assert_eq!(scoped_version(meta(1, &[v5])).await, IndexVersion::V5);
    assert_eq!(scoped_version(meta(1, &[v5, v5_6])).await, IndexVersion::V5);

    // Older versions of motiva did not copy the fields 5.6 queries rely on.
    assert_eq!(scoped_version(meta(0, &[v5_6])).await, IndexVersion::V5);
    assert_eq!(scoped_version(json!(null)).await, IndexVersion::V5);
  }

  #[tokio::test]
  async fn refresh_index_state_not_ready() {
    // Missing index (empty mock).
    let server = MockServer::start().await;
    let provider = provider(&server);

    provider.refresh_index_state().await;

    assert!(!provider.ready());
    assert_eq!(provider.state.read().unwrap().scoped_index, None);
  }

  #[tokio::test]
  async fn refresh_index_state_red_index() {
    let server = MockServer::start().await;

    mount_aliases(&server, &["yente-entities-default-014004011-20240101000000-abc"]).await;

    Mock::given(method("HEAD")).and(path("/yente-entities")).respond_with(ResponseTemplate::new(200)).mount(&server).await;

    Mock::given(method("GET"))
      .and(path("/_cluster/health/yente-entities"))
      .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "status": "red" })))
      .mount(&server)
      .await;

    let provider = provider(&server);
    provider.refresh_index_state().await;

    assert!(!provider.ready());
  }

  #[cfg(feature = "aws")]
  #[tokio::test]
  async fn refresh_index_state_serverless_uses_index_exists() {
    let server = MockServer::start().await;

    mount_aliases(&server, &["yente-entities-default-014004011-20240101000000-abc"]).await;

    Mock::given(method("HEAD")).and(path("/yente-entities")).respond_with(ResponseTemplate::new(200)).mount(&server).await;

    let provider = ElasticsearchProvider {
      serverless: true,
      ..provider(&server)
    };

    provider.refresh_index_state().await;

    assert!(provider.ready());
    assert_eq!(provider.index_version(), IndexVersion::V4);
  }
}
