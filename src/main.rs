mod auth;
mod egress;
mod executor;
mod handlers;
mod models;
mod session;
mod telemetry;

use axum::{
    Router,
    extract::DefaultBodyLimit,
    middleware,
    routing::{get, post},
};
use std::env;
use std::net::SocketAddr;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

fn main() {
    // curl, httpfs's HTTP client, connects straight to a host NO_PROXY names, around the proxy a
    // locked request's traffic has to take (see egress.rs).
    for name in ["NO_PROXY", "no_proxy"] {
        // SAFETY: no other thread exists yet to read the environment at the same time.
        unsafe { env::remove_var(name) };
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("could not start the Tokio runtime")
        .block_on(serve());
}

async fn serve() {
    let filter =
        EnvFilter::try_from_env("FLOCI_DUCK_LOG").unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .fmt_fields(telemetry::CorrelationFields)
        .with_env_filter(filter)
        .init();

    let token = match auth::token_from_sources(
        env::var_os("FLOCI_DUCK_TOKEN"),
        env::var_os("FLOCI_DUCK_TOKEN_FILE"),
    ) {
        Ok(token) => token,
        Err(message) => {
            error!("{}", message);
            std::process::exit(1);
        }
    };
    if token.is_none() {
        warn!(
            "Neither FLOCI_DUCK_TOKEN nor FLOCI_DUCK_TOKEN_FILE is set: /query and /execute accept requests from anyone who can reach this port"
        );
    }

    let api = Router::new()
        .route("/execute", post(handlers::handle_execute))
        .route("/query", post(handlers::handle_query))
        .route_layer(middleware::from_fn_with_state(token, auth::require_token));
    let app = Router::new()
        .route("/health", get(|| async { "OK" }))
        .merge(api)
        .layer(DefaultBodyLimit::max(1024 * 1024));

    let port = env::var("FLOCI_DUCK_PORT").unwrap_or_else(|_| "3000".to_string());
    let addr: SocketAddr = format!("0.0.0.0:{}", port)
        .parse()
        .expect("Invalid address");

    if let Err(e) = executor::preflight() {
        tracing::warn!(
            "Preflight failed, httpfs will be installed on first request: {:?}",
            e
        );
    }

    info!("Starting floci-duck sidecar on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
