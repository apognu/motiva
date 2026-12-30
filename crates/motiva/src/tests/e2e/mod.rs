use std::{collections::HashMap, str::FromStr};

use hurl::{
  runner::{self, RunnerOptionsBuilder, Value, VariableSet},
  util::logger::{ErrorFormat, LoggerOptionsBuilder},
};
use hurl_core::input::Input;

use jiff::Span;
use libmotiva::{ElasticsearchProvider, EsOptions, IndexProvider};
use tokio::net::TcpListener;

use crate::{api::config::Config, run};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "end-to-end tests can only be run manually"]
async fn e2e() {
  let provider = ElasticsearchProvider::new(option_env!("INDEX_URL").unwrap_or_else(|| "http://localhost:9200"), EsOptions::default())
    .await
    .unwrap();

  let detected_version = provider.index_version();

  let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
  let addr = listener.local_addr().unwrap();

  let mut weights = HashMap::new();
  weights.insert("identifier_mismatch".into(), -0.3);

  let config = Config {
    listener: Some(listener),
    request_timeout: Span::from_str("10s").unwrap(),
    enrichment_max_recursion: 2,
    enrichment_query_limit: 200,
    match_candidates: 10,
    weights,
    ..Default::default()
  };

  tokio::spawn(async move {
    run(config, provider).await.unwrap();
  });

  let logger = LoggerOptionsBuilder::new().color(true).error_format(ErrorFormat::Short).build();
  let index_version = std::env::var("EXPECTED_INDEX_VERSION").unwrap_or_else(|_| ".*".into());

  let vars = VariableSet::from(&HashMap::from_iter([
    ("baseUrl".into(), Value::String(addr.to_string())),
    ("indexVersion".into(), Value::String(index_version)),
  ]));
  let opts = RunnerOptionsBuilder::default().build();

  let mut patterns = vec!["*.hurl".to_string(), format!("{detected_version}/*.hurl")];

  // Creating a scoped index replaces the existing one, so that is left to whoever runs the tests.
  if std::env::var("E2E_SCOPED_INDEX").is_ok_and(|enabled| enabled == "1") {
    patterns.push("scoped/*.hurl".to_string());
    patterns.push(format!("scoped/{detected_version}/*.hurl"));
  }

  let specs = patterns
    .into_iter()
    .flat_map(|pattern| glob::glob(&format!("{}/src/tests/e2e/specs/{pattern}", env!("CARGO_MANIFEST_DIR"))).unwrap());

  for path in specs {
    let Ok(path) = path else {
      continue;
    };

    let input = Input::new(&path.display().to_string());
    let content = input.read_to_string().unwrap();

    let result = runner::run(&content, Some(&input), &opts, &vars, &logger).unwrap();

    assert_eq!(result.errors().len(), 0);
  }
}
