//! Point-in-time CME contract definitions and trading status served by Market Replay.

mod parquet_rows;
mod repository;

use crate::repository::{InvalidQuery, Params, Repository};
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::io;
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Clone)]
struct AppState {
    repository: Repository,
    readers: Arc<Semaphore>,
}

pub fn router(parsed_dir: &std::path::Path) -> Router {
    let api = Router::new()
        .route("/health", get(health))
        .route("/summary", get(summary))
        .route("/definitions", get(definitions))
        .route("/definitions/overview", get(overview))
        .route("/definitions/{symbol}", get(history))
        .route("/status/symbols", get(status_symbols))
        .route("/status", get(status))
        .fallback(|| async { error(StatusCode::NOT_FOUND, "接口不存在") })
        .with_state(AppState {
            repository: Repository::new(parsed_dir),
            readers: Arc::new(Semaphore::new(4)),
        });
    let page = || async {
        asset(
            "text/html; charset=utf-8",
            include_bytes!("assets/index.html"),
        )
    };
    Router::new()
        .route("/cme-reference", get(page))
        .route("/cme-reference/", get(page))
        .route(
            "/cme-reference/app.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_bytes!("assets/app.js"),
                )
            }),
        )
        .route(
            "/cme-reference/styles.css",
            get(|| async {
                asset(
                    "text/css; charset=utf-8",
                    include_bytes!("assets/styles.css"),
                )
            }),
        )
        .route(
            "/cme-reference/fonts/wqy-microhei-cjk.woff2",
            get(|| async {
                asset(
                    "font/woff2",
                    include_bytes!("assets/fonts/wqy-microhei-cjk.woff2"),
                )
            }),
        )
        .route(
            "/cme-reference/fonts/wqy-microhei.COPYRIGHT",
            get(|| async {
                asset(
                    "text/plain; charset=utf-8",
                    include_bytes!("assets/fonts/wqy-microhei.COPYRIGHT"),
                )
            }),
        )
        .nest("/api/cme-reference", api)
}

fn asset(content_type: &'static str, bytes: &'static [u8]) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        bytes,
    )
        .into_response()
}

fn error(status: StatusCode, message: &str) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"error": {"status": status.as_u16(), "message": message}})),
    )
        .into_response()
}

async fn read(
    state: AppState,
    query: impl FnOnce(Repository) -> anyhow::Result<Value> + Send + 'static,
) -> Response {
    let Ok(permit) = state.readers.acquire_owned().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "CME 数据服务正在停止");
    };
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        query(state.repository)
    })
    .await;
    match result {
        Ok(Ok(payload)) => ([(header::CACHE_CONTROL, "no-store")], Json(payload)).into_response(),
        Ok(Err(err)) => {
            if let Some(invalid) = err.downcast_ref::<InvalidQuery>() {
                return error(StatusCode::BAD_REQUEST, &invalid.to_string());
            }
            eprintln!("CME reference query failed: {err:#}");
            if err
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound)
            {
                error(StatusCode::SERVICE_UNAVAILABLE, "CME 参考数据文件不可用")
            } else {
                error(StatusCode::INTERNAL_SERVER_ERROR, "CME 参考数据查询失败")
            }
        }
        Err(err) => {
            eprintln!("CME reference read task failed: {err}");
            error(StatusCode::INTERNAL_SERVER_ERROR, "CME 参考数据查询失败")
        }
    }
}

async fn health(State(state): State<AppState>) -> Response {
    read(state, |repository| repository.health()).await
}

async fn summary(State(state): State<AppState>) -> Response {
    read(state, |repository| repository.summary()).await
}

async fn definitions(State(state): State<AppState>, Query(params): Query<Params>) -> Response {
    read(state, move |repository| repository.definitions(&params)).await
}

async fn overview(State(state): State<AppState>, Query(params): Query<Params>) -> Response {
    read(state, move |repository| repository.overview(&params)).await
}

async fn history(
    State(state): State<AppState>,
    Path(symbol): Path<String>,
    Query(params): Query<Params>,
) -> Response {
    read(state, move |repository| {
        repository.history(&symbol, &params)
    })
    .await
}

async fn status_symbols(State(state): State<AppState>, Query(params): Query<Params>) -> Response {
    read(state, move |repository| repository.status_symbols(&params)).await
}

async fn status(State(state): State<AppState>, Query(params): Query<Params>) -> Response {
    read(state, move |repository| repository.status(&params)).await
}
