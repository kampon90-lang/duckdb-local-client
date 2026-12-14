#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod auth;
mod cli;
mod db;
mod dialogs;
mod error;
mod excel;
mod format;
mod routes;
mod spatial;
mod sql;
mod state;
mod types;

use axum::{
    Router, middleware,
    routing::{get, post},
};
use duckdb::Connection;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{broadcast, watch};

use crate::{
    auth::{auth_middleware, generate_session_token, static_handler},
    db::init_connection,
    state::{
        AppState, PREFERRED_PORT, ResourceConfig, configured_shutdown_grace_secs,
        configured_startup_timeout_secs,
    },
};

pub fn build_router(state: AppState) -> Router {
    let api_routes = Router::new()
        .route("/ws", get(routes::ws_handler))
        .route("/query", post(routes::run_query))
        .route("/explain", post(routes::explain_query_handler))
        .route("/column-profile", post(routes::column_profile_handler))
        .route("/count-rows", post(routes::count_rows))
        .route("/validate", post(routes::validate_sql))
        .route("/export", post(routes::export_query))
        .route(
            "/export-multi-xlsx",
            post(routes::export_multi_sheet_handler),
        )
        .route("/schema", get(routes::get_schema))
        .route("/view-sql", post(routes::get_view_sql))
        .route("/materialize", post(routes::materialize_view))
        .route("/table-diff", post(routes::table_diff_handler))
        .route("/spatial/load", post(routes::load_spatial_endpoint))
        .route("/cancel", post(routes::cancel_query))
        .route("/pick-files", post(routes::pick_files))
        .route("/csv/pick", post(routes::pick_csv_for_wizard))
        .route("/csv/preview", post(routes::preview_csv_wizard_handler))
        .route("/csv/create-view", post(routes::create_csv_wizard_view))
        .route("/create-views", post(routes::create_views_from_files))
        .route("/import-excel", post(routes::import_excel_files))
        .route("/import-gis", post(routes::import_gis_files))
        .route("/create-folder-view", post(routes::create_view_from_folder))
        .route("/drop-object", post(routes::drop_object))
        .route("/clear-all", post(routes::clear_all_objects))
        .route("/db/open", post(routes::open_db_file))
        .route("/db/save", post(routes::save_db_file))
        .route("/db/memory", post(routes::reset_memory_db))
        .route("/db/attach", post(routes::attach_db_file))
        .route("/db/detach", post(routes::detach_db_file))
        .route("/sql/open", post(routes::open_sql_file))
        .route("/sql/save", post(routes::save_sql_file))
        .route("/snippets", get(routes::get_snippets))
        .route("/snippets/save", post(routes::save_snippets))
        .route("/resources", get(routes::get_resources))
        .route("/resources/config", post(routes::update_resources_config))
        .route("/resources/pick-temp-dir", post(routes::pick_temp_dir))
        .route("/shutdown", post(routes::shutdown_server))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    Router::new()
        .nest("/api", api_routes)
        .fallback(static_handler)
        .with_state(state)
}

fn main() {
    match cli::try_run_cli() {
        cli::CliAction::Exit(code) => std::process::exit(code),
        cli::CliAction::StartServer => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("ไม่สามารถสร้าง Tokio runtime ได้");
            rt.block_on(run_server());
        }
    }
}

async fn run_server() {
    let (listener, using_fallback_port) =
        match tokio::net::TcpListener::bind(("127.0.0.1", PREFERRED_PORT)).await {
            Ok(l) => (l, false),
            Err(_) => (
                tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("Bind port ไม่สำเร็จ"),
                true,
            ),
        };
    let addr = listener.local_addr().unwrap();
    let bound_port = addr.port();

    let resource_cfg = Arc::new(Mutex::new(ResourceConfig::default()));
    let conn = Connection::open_in_memory().expect("ไม่สามารถเปิด DuckDB In-memory ได้");
    init_connection(&conn, &resource_cfg);
    let meta_conn = conn
        .try_clone()
        .expect("ไม่สามารถสร้าง DuckDB metadata connection ได้");
    let interrupt = conn.interrupt_handle();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let (ws_events_tx, _) = broadcast::channel::<String>(128);
    let session_token = Arc::new(generate_session_token());
    let shutdown_grace_secs = configured_shutdown_grace_secs();
    let startup_timeout_secs = configured_startup_timeout_secs();

    let state = AppState {
        conn: Arc::new(Mutex::new(conn)),
        meta_conn: Arc::new(Mutex::new(meta_conn)),
        interrupt: Arc::new(Mutex::new(interrupt)),
        db_path: Arc::new(Mutex::new(None)),
        resource_cfg,
        shutdown_tx: shutdown_tx.clone(),
        ws_events_tx,
        active_clients: Arc::new(AtomicUsize::new(0)),
        ever_connected: Arc::new(AtomicBool::new(false)),
        session_token: session_token.clone(),
        bound_port,
        using_fallback_port,
        shutdown_grace_secs,
    };

    let watchdog_state = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(startup_timeout_secs)).await;
        if !watchdog_state.ever_connected.load(Ordering::SeqCst)
            && !*watchdog_state.shutdown_tx.borrow()
        {
            watchdog_state.trigger_interrupt();
            let _ = watchdog_state.shutdown_tx.send(true);
        }
    });

    let app = build_router(state);
    let launch_url = format!("http://{addr}/?token={session_token}");

    println!("DuckDB Local Client running at http://{addr}");
    let _ = open::that(&launch_url);

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|&v| v).await;
        })
        .await
        .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_test_server() -> (u16, String, watch::Sender<bool>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let resource_cfg = Arc::new(Mutex::new(ResourceConfig::default()));
        let conn = Connection::open_in_memory().unwrap();
        let meta_conn = conn.try_clone().unwrap();
        let interrupt = conn.interrupt_handle();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (ws_events_tx, _) = broadcast::channel::<String>(32);
        let token = generate_session_token();

        let state = AppState {
            conn: Arc::new(Mutex::new(conn)),
            meta_conn: Arc::new(Mutex::new(meta_conn)),
            interrupt: Arc::new(Mutex::new(interrupt)),
            db_path: Arc::new(Mutex::new(None)),
            resource_cfg,
            shutdown_tx: shutdown_tx.clone(),
            ws_events_tx,
            active_clients: Arc::new(AtomicUsize::new(0)),
            ever_connected: Arc::new(AtomicBool::new(false)),
            session_token: Arc::new(token.clone()),
            bound_port: port,
            using_fallback_port: false,
            shutdown_grace_secs: 30,
        };

        let app = build_router(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.wait_for(|&v| v).await;
                })
                .await;
        });

        (port, token, shutdown_tx)
    }

    async fn send_raw_http(port: u16, raw_request: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream.write_all(raw_request.as_bytes()).await.unwrap();

        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        let read_headers = async {
            loop {
                let n = stream.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), read_headers)
            .await
            .expect("timed out waiting for HTTP response headers");

        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn security_rejects_unauthenticated_and_cross_site_requests() {
        let (port, token, shutdown_tx) = spawn_test_server().await;

        let resp1 = send_raw_http(
            port,
            &format!(
                "POST /api/clear-all HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            resp1.starts_with("HTTP/1.1 403"),
            "expected 403, got: {resp1}"
        );

        let resp2 = send_raw_http(
            port,
            &format!(
                "GET /api/schema HTTP/1.1\r\nHost: evil.example.com\r\nCookie: {}={token}\r\nConnection: close\r\n\r\n",
                auth::COOKIE_NAME
            ),
        )
        .await;
        assert!(
            resp2.starts_with("HTTP/1.1 403"),
            "expected 403, got: {resp2}"
        );

        let resp3 = send_raw_http(
            port,
            &format!("GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(
            resp3.starts_with("HTTP/1.1 403"),
            "expected 403, got: {resp3}"
        );

        let resp4 = send_raw_http(
            port,
            &format!(
                "GET /api/ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: https://evil.example.com\r\nCookie: {}={token}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
                auth::COOKIE_NAME
            ),
        )
        .await;
        assert!(
            resp4.starts_with("HTTP/1.1 403"),
            "expected 403, got: {resp4}"
        );

        let resp5 = send_raw_http(
            port,
            &format!(
                "GET /?token={token} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            resp5.starts_with("HTTP/1.1 303"),
            "expected 303, got: {resp5}"
        );
        let lower5 = resp5.to_ascii_lowercase();
        assert!(lower5.contains("httponly") && lower5.contains("samesite=strict"));

        let resp6 = send_raw_http(
            port,
            &format!(
                "GET /api/schema HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nCookie: {}={token}\r\nConnection: close\r\n\r\n",
                auth::COOKIE_NAME
            ),
        )
        .await;
        assert!(
            resp6.starts_with("HTTP/1.1 200"),
            "expected 200, got: {resp6}"
        );

        let _ = shutdown_tx.send(true);
    }
}
