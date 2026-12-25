use std::error::Error;

use axum::{
  Json,
  http::StatusCode,
  response::{IntoResponse, Response},
};
use libmotiva::prelude::*;
use serde_json::json;
use tracing::*;

pub(super) struct ApiError(pub StatusCode, pub String, pub Option<Vec<String>>);

#[derive(Debug, thiserror::Error)]
#[allow(dead_code)]
pub enum AppError {
  #[error("bad request")]
  BadRequest,
  #[error("invalid credentials")]
  InvalidCredentials,
  #[error("missing resource")]
  ResourceNotFound,
  #[error("missing scope")]
  ScopeNotFound(String),
  #[error("server error, please check your logs for more information")]
  ServerError,
  #[error("the index is not ready, please try again later")]
  ServiceUnavailable,
  #[error(transparent)]
  OtherError(#[from] anyhow::Error),

  #[error("invalid configuration: {0}")]
  ConfigError(String),
  #[error("error from indexer: {0}")]
  IndexError(String),

  #[error("{0}")]
  QueryTooComplex(String),

  #[error("invalid query parameter")]
  InvalidQuery(#[from] axum::extract::rejection::QueryRejection),
}

impl From<MotivaError> for AppError {
  fn from(value: MotivaError) -> Self {
    match value {
      MotivaError::ConfigError(err) => AppError::ConfigError(err),
      MotivaError::MissingIndex(_) => AppError::ServerError,
      MotivaError::IndexUnavailable => AppError::ServiceUnavailable,
      MotivaError::ScopeNotFound(scope) => AppError::ScopeNotFound(scope),
      MotivaError::IndexError(err) => AppError::IndexError(err.to_string()),
      MotivaError::InvalidSchema(_) => AppError::BadRequest,
      err @ MotivaError::QueryTooComplex(_) => AppError::QueryTooComplex(err.to_string()),
      MotivaError::ResourceNotFound => AppError::ResourceNotFound,
      MotivaError::OtherError(err) => AppError::OtherError(err),
    }
  }
}

impl IntoResponse for AppError {
  fn into_response(self) -> Response {
    error!(error = self.source(), "{}", self.to_string());

    ApiError::from(&self).into_response()
  }
}

impl From<&AppError> for ApiError {
  fn from(value: &AppError) -> Self {
    match value {
      AppError::BadRequest => ApiError(StatusCode::BAD_REQUEST, value.to_string(), None),
      AppError::QueryTooComplex(_) => ApiError(StatusCode::BAD_REQUEST, value.to_string(), None),
      AppError::InvalidCredentials => ApiError(StatusCode::UNAUTHORIZED, value.to_string(), None),
      AppError::ResourceNotFound => ApiError(StatusCode::NOT_FOUND, value.to_string(), None),
      AppError::ScopeNotFound(scope) => ApiError(StatusCode::NOT_FOUND, value.to_string(), Some(vec![format!("scope {scope} not found in the index")])),
      AppError::ServiceUnavailable => ApiError(StatusCode::SERVICE_UNAVAILABLE, value.to_string(), None),
      AppError::IndexError(_) => ApiError(StatusCode::INTERNAL_SERVER_ERROR, value.to_string(), None),
      AppError::InvalidQuery(err) => ApiError(StatusCode::BAD_REQUEST, value.to_string(), Some(vec![err.to_string()])),
      AppError::OtherError(inner) if inner.is::<AppError>() => match inner.downcast_ref::<AppError>() {
        Some(inner) => inner.into(),
        _ => ApiError(StatusCode::INTERNAL_SERVER_ERROR, value.to_string(), None),
      },
      _ => ApiError(StatusCode::INTERNAL_SERVER_ERROR, value.to_string(), None),
    }
  }
}

impl IntoResponse for ApiError {
  fn into_response(self) -> Response {
    let payload = match self.2 {
      Some(details) => json!({
          "message": self.1.to_string(),
          "details": details,
      }),
      None => json!({
          "message": self.1.to_string(),
      }),
    };

    (self.0, Json(payload)).into_response()
  }
}

#[cfg(test)]
mod tests {
  use std::io::{self, ErrorKind};

  use axum::{
    body::to_bytes,
    extract::Query,
    http::Uri,
    response::{IntoResponse, Response},
  };
  use libmotiva::{MatchParams, MotivaError};
  use reqwest::StatusCode;
  use serde_json::json;
  use serde_json_assert::assert_json_include;

  use crate::api::errors::AppError;

  #[tokio::test]
  async fn motiva_error_to_app() {
    let expecteds = vec![
      (
        MotivaError::ConfigError("config error".into()),
        StatusCode::INTERNAL_SERVER_ERROR,
        "invalid configuration: config error",
      ),
      (MotivaError::ResourceNotFound, StatusCode::NOT_FOUND, "missing resource"),
      (MotivaError::ScopeNotFound("unknown".into()), StatusCode::NOT_FOUND, "missing scope"),
      (
        MotivaError::IndexError(io::Error::new(ErrorKind::AddrInUse, anyhow::anyhow!("index error")).into()),
        StatusCode::INTERNAL_SERVER_ERROR,
        "error from indexer: IO error: index error",
      ),
      (MotivaError::InvalidSchema("invalid schema".into()), StatusCode::BAD_REQUEST, "bad request"),
      (MotivaError::QueryTooComplex("too many names".into()), StatusCode::BAD_REQUEST, "query too complex: too many names"),
      (MotivaError::IndexUnavailable, StatusCode::SERVICE_UNAVAILABLE, "the index is not ready, please try again later"),
      (MotivaError::OtherError(anyhow::anyhow!("any error")), StatusCode::INTERNAL_SERVER_ERROR, "any error"),
    ];

    for (error, status, message) in expecteds {
      let expected: AppError = error.into();
      let resp: Response = expected.into_response();

      assert_eq!(resp.status(), status);

      let body: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 128).await.unwrap()).unwrap();

      assert_json_include!(
          actual: body,
          expected: json!({
              "message": message
          })
      );
    }
  }

  #[tokio::test]
  async fn error_to_response() {
    let uri: Uri = "https://example.com/path?threshold=invalid".parse().unwrap();

    let expecteds = vec![
      (AppError::BadRequest, StatusCode::BAD_REQUEST, "bad request"),
      (
        AppError::InvalidQuery(Query::<MatchParams>::try_from_uri(&uri).unwrap_err()),
        StatusCode::BAD_REQUEST,
        "invalid query parameter",
      ),
      (AppError::ResourceNotFound, StatusCode::NOT_FOUND, "missing resource"),
      (AppError::InvalidCredentials, StatusCode::UNAUTHORIZED, "invalid credentials"),
      (AppError::IndexError("index error".into()), StatusCode::INTERNAL_SERVER_ERROR, "error from indexer: index error"),
      (AppError::ConfigError("config error".into()), StatusCode::INTERNAL_SERVER_ERROR, "invalid configuration: config error"),
      (AppError::ServerError, StatusCode::INTERNAL_SERVER_ERROR, "server error, please check your logs for more information"),
      (AppError::ServiceUnavailable, StatusCode::SERVICE_UNAVAILABLE, "the index is not ready, please try again later"),
      (AppError::OtherError(anyhow::anyhow!("any error")), StatusCode::INTERNAL_SERVER_ERROR, "any error"),
    ];

    for (error, status, message) in expecteds {
      let resp: Response = error.into_response();

      assert_eq!(resp.status(), status);

      let body: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 128).await.unwrap()).unwrap();

      assert_json_include!(
          actual: body,
          expected: json!({
              "message": message
          })
      );
    }
  }
}
