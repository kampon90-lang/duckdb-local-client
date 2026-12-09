#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use axum::{
    Json, Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{StatusCode, Uri, header},
    response::IntoResponse,
    routing::{get, post},
};
use calamine::{Data, Reader, open_workbook_auto};
use duckdb::{
    Connection, InterruptHandle, appender_params_from_iter,
    types::{Value, ValueRef},
};
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{BufReader, BufWriter, Write},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

const PREFERRED_PORT: u16 = 42130;

#[derive(RustEmbed)]
#[folder = "web/"]
struct Assets;

#[derive(Clone)]
struct AppState {
    conn: Arc<Mutex<Connection>>,
    interrupt: Arc<Mutex<Arc<InterruptHandle>>>,
    db_path: Arc<Mutex<Option<String>>>,
    shutdown_tx: watch::Sender<bool>,
    active_clients: Arc<AtomicUsize>,
}

#[derive(Deserialize)]
struct QueryRequest {
    sql: String,
    #[serde(default = "default_max_rows")]
    max_rows: usize,
}

fn default_max_rows() -> usize {
    1000
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
struct ExportRequest {
    sql: String,
    #[serde(default = "default_true")]
    csv_bom: bool,
}

#[derive(Serialize)]
struct QueryResponse {
    columns: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
    row_count: usize,
    truncated: bool,
    statements_executed: usize,
    elapsed_ms: u128,
}

#[derive(Serialize)]
struct ExportResponse {
    cancelled: bool,
    path: Option<String>,
    format_label: String,
    elapsed_ms: u128,
}

#[derive(Serialize)]
struct SchemaColumn {
    name: String,
    data_type: String,
}

#[derive(Serialize)]
struct SchemaObject {
    name: String,
    kind: String,
    columns: Vec<SchemaColumn>,
}

#[derive(Serialize)]
struct SchemaResponse {
    threads: String,
    db_label: String,
    db_path: Option<String>,
    spatial_loaded: bool,
    spatial_path: Option<String>,
    objects: Vec<SchemaObject>,
}

#[derive(Serialize)]
struct SpatialLoadResponse {
    loaded: bool,
    message: String,
    install_path: Option<String>,
}

#[derive(Serialize)]
struct DbActionResponse {
    cancelled: bool,
    db_label: String,
    db_path: Option<String>,
    message: String,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Serialize)]
struct PickFilesResponse {
    paths: Vec<String>,
    suggested_sql: Option<String>,
}

#[derive(Serialize)]
struct CreateViewsResponse {
    created: Vec<String>,
    suggested_sql: Option<String>,
    detail: Option<String>,
}

#[derive(Deserialize)]
struct DropObjectRequest {
    name: String,
    kind: String,
}

#[derive(Serialize)]
struct DropResponse {
    dropped: usize,
}

#[derive(Serialize)]
struct OpenSqlResponse {
    cancelled: bool,
    path: Option<String>,
    filename: Option<String>,
    content: Option<String>,
}

#[derive(Deserialize)]
struct SaveSqlRequest {
    content: String,
    suggested_name: Option<String>,
}

#[derive(Serialize)]
struct SaveSqlResponse {
    cancelled: bool,
    path: Option<String>,
    filename: Option<String>,
}

#[tokio::main]
async fn main() {
    let conn = Connection::open_in_memory().expect("ไม่สามารถเปิด DuckDB In-memory ได้");
    init_connection(&conn);
    let interrupt = conn.interrupt_handle();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let state = AppState {
        conn: Arc::new(Mutex::new(conn)),
        interrupt: Arc::new(Mutex::new(interrupt)),
        db_path: Arc::new(Mutex::new(None)),
        shutdown_tx,
        active_clients: Arc::new(AtomicUsize::new(0)),
    };

    let app = Router::new()
        .route("/api/ws", get(ws_handler))
        .route("/api/query", post(run_query))
        .route("/api/export", post(export_query))
        .route("/api/schema", get(get_schema))
        .route("/api/spatial/load", post(load_spatial_endpoint))
        .route("/api/cancel", post(cancel_query))
        .route("/api/pick-files", post(pick_files))
        .route("/api/create-views", post(create_views_from_files))
        .route("/api/import-excel", post(import_excel_files))
        .route("/api/import-gis", post(import_gis_files))
        .route("/api/create-folder-view", post(create_view_from_folder))
        .route("/api/drop-object", post(drop_object))
        .route("/api/clear-all", post(clear_all_objects))
        .route("/api/db/open", post(open_db_file))
        .route("/api/db/save", post(save_db_file))
        .route("/api/db/memory", post(reset_memory_db))
        .route("/api/sql/open", post(open_sql_file))
        .route("/api/sql/save", post(save_sql_file))
        .route("/api/shutdown", post(shutdown_server))
        .fallback(static_handler)
        .with_state(state);

    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", PREFERRED_PORT)).await {
        Ok(l) => l,
        Err(_) => tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Bind port ไม่สำเร็จ"),
    };
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}");

    println!("DuckDB Local Client running at {url}");
    let _ = open::that(&url);

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|&v| v).await;
        })
        .await
        .unwrap();
}

// --- Spatial Extension Portable Discovery & Loading ---

fn find_file_recursive(dir: &Path, filename: &str, max_depth: usize) -> Option<String> {
    let entries = std::fs::read_dir(dir).ok()?;
    let mut subdirs = Vec::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file() {
            if p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.eq_ignore_ascii_case(filename))
            {
                return Some(p.to_string_lossy().replace('\\', "/"));
            }
        } else if p.is_dir() && max_depth > 0 {
            subdirs.push(p);
        }
    }
    for sub in subdirs {
        if let Some(found) = find_file_recursive(&sub, filename, max_depth - 1) {
            return Some(found);
        }
    }
    None
}

fn find_local_spatial_extension() -> Option<String> {
    let exe_dir = std::env::current_exe().ok()?.parent()?.to_path_buf();
    let direct = exe_dir.join("spatial.duckdb_extension");
    if direct.is_file() {
        return Some(direct.to_string_lossy().replace('\\', "/"));
    }
    let ext_dir = exe_dir.join("extensions");
    if ext_dir.is_dir() {
        if let Some(found) = find_file_recursive(&ext_dir, "spatial.duckdb_extension", 4) {
            return Some(found);
        }
    }
    None
}

fn get_spatial_status(conn: &Connection) -> (bool, Option<String>) {
    let loaded = conn
        .query_row(
            "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'spatial' LIMIT 1",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap_or(false);

    let install_path = conn
        .query_row(
            "SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'spatial' AND installed LIMIT 1",
            [],
            |row| row.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .or_else(find_local_spatial_extension);

    (loaded, install_path)
}

fn try_load_spatial_offline(conn: &Connection) -> Result<String, String> {
    let (loaded, _) = get_spatial_status(conn);
    if loaded {
        return Ok("Spatial Extension พร้อมใช้งานแล้ว".into());
    }

    if let Some(local_path) = find_local_spatial_extension() {
        let escaped = local_path.replace('\'', "''");
        if conn.execute_batch(&format!("LOAD '{escaped}';")).is_ok() {
            return Ok(format!("โหลด Spatial จากไฟล์พกพา: {local_path}"));
        }
    }

    conn.execute_batch("LOAD spatial;")
        .map_err(|e| e.to_string())?;
    Ok("โหลด Spatial จากแคชในเครื่องสำเร็จ".into())
}

fn ensure_spatial_loaded(conn: &Connection) -> Result<String, String> {
    if let Ok(msg) = try_load_spatial_offline(conn) {
        return Ok(msg);
    }

    conn.execute_batch("INSTALL spatial; LOAD spatial;")
        .map_err(|e| {
            format!(
                "โหลด Spatial ไม่สำเร็จ (หากไม่มีอินเทอร์เน็ต ให้วางไฟล์ spatial.duckdb_extension ไว้ในโฟลเดอร์ extensions/ ข้างไฟล์ .exe): {e}"
            )
        })?;
    Ok("ติดตั้งและโหลด Spatial Extension สำเร็จ".into())
}

fn init_connection(conn: &Connection) {
    // โหลดอัตโนมัติเฉพาะจากไฟล์พกพาหรือแคชในเครื่อง (ไม่ต่อเน็ตตอนเปิดโปรแกรม)
    let _ = try_load_spatial_offline(conn);
}

async fn load_spatial_endpoint(State(state): State<AppState>) -> impl IntoResponse {
    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let message = ensure_spatial_loaded(&conn)?;
        let (loaded, install_path) = get_spatial_status(&conn);
        Ok::<SpatialLoadResponse, String>(SpatialLoadResponse {
            loaded,
            message,
            install_path,
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

fn trigger_interrupt(state: &AppState) {
    if let Ok(guard) = state.interrupt.lock() {
        guard.interrupt();
    }
}

fn current_db_info(db_path_mutex: &Mutex<Option<String>>) -> (String, Option<String>) {
    let path = db_path_mutex.lock().ok().and_then(|g| g.clone());
    let label = match &path {
        Some(p) => Path::new(p)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(p.as_str())
            .to_string(),
        None => ":memory:".to_string(),
    };
    (label, path)
}

async fn static_handler(uri: Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };

    match Assets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path)
                .first_or_octet_stream()
                .as_ref()
                .to_string();
            ([(header::CONTENT_TYPE, mime)], content.data).into_response()
        }
        None => (StatusCode::NOT_FOUND, "404 Not Found").into_response(),
    }
}

async fn get_schema(State(state): State<AppState>) -> impl IntoResponse {
    let conn = state.conn.clone();
    let db_path = state.db_path.clone();
    let result = tokio::task::spawn_blocking(move || fetch_schema(&conn, &db_path)).await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse { error: e }),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

fn fetch_schema(
    conn_mutex: &Mutex<Connection>,
    db_path_mutex: &Mutex<Option<String>>,
) -> Result<SchemaResponse, String> {
    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let (db_label, db_path) = current_db_info(db_path_mutex);
    let (spatial_loaded, spatial_path) = get_spatial_status(&conn);

    let threads: String = conn
        .query_row("SELECT current_setting('threads')::VARCHAR", [], |row| {
            row.get(0)
        })
        .unwrap_or_else(|_| "auto".to_string());

    let mut obj_stmt = conn
        .prepare(
            "SELECT table_name AS name, 'TABLE' AS kind
             FROM duckdb_tables()
             WHERE schema_name = 'main' AND NOT internal
             UNION ALL
             SELECT view_name AS name, 'VIEW' AS kind
             FROM duckdb_views()
             WHERE schema_name = 'main' AND NOT internal
             ORDER BY kind, name",
        )
        .map_err(|e| e.to_string())?;

    let mut raw_objects: Vec<(String, String)> = Vec::new();
    let mut obj_rows = obj_stmt.query([]).map_err(|e| e.to_string())?;
    while let Some(row) = obj_rows.next().map_err(|e| e.to_string())? {
        let name: String = row.get(0).map_err(|e| e.to_string())?;
        let kind: String = row.get(1).map_err(|e| e.to_string())?;
        raw_objects.push((name, kind));
    }

    let mut cols_by_table: BTreeMap<String, Vec<SchemaColumn>> = BTreeMap::new();
    if let Ok(mut col_stmt) = conn.prepare(
        "SELECT table_name, column_name, data_type
         FROM duckdb_columns()
         WHERE schema_name = 'main' AND NOT internal
         ORDER BY table_name, column_index",
    ) {
        if let Ok(mut col_rows) = col_stmt.query([]) {
            while let Ok(Some(row)) = col_rows.next() {
                if let (Ok(t), Ok(c), Ok(dt)) = (
                    row.get::<_, String>(0),
                    row.get::<_, String>(1),
                    row.get::<_, String>(2),
                ) {
                    cols_by_table.entry(t).or_default().push(SchemaColumn {
                        name: c,
                        data_type: dt,
                    });
                }
            }
        }
    }

    let mut objects = Vec::with_capacity(raw_objects.len());
    for (name, kind) in raw_objects {
        let mut columns = cols_by_table.remove(&name).unwrap_or_default();

        if columns.is_empty() {
            let escaped = name.replace('"', "\"\"");
            if let Ok(mut d_stmt) = conn.prepare(&format!("DESCRIBE \"{escaped}\"")) {
                if let Ok(mut d_rows) = d_stmt.query([]) {
                    while let Ok(Some(row)) = d_rows.next() {
                        if let (Ok(c), Ok(dt)) = (row.get::<_, String>(0), row.get::<_, String>(1))
                        {
                            columns.push(SchemaColumn {
                                name: c,
                                data_type: dt,
                            });
                        }
                    }
                }
            }
        }

        objects.push(SchemaObject {
            name,
            kind,
            columns,
        });
    }

    Ok(SchemaResponse {
        threads,
        db_label,
        db_path,
        spatial_loaded,
        spatial_path,
        objects,
    })
}

fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut block_comment_depth: usize = 0;

    while let Some(c) = chars.next() {
        if in_line_comment {
            current.push(c);
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if block_comment_depth > 0 {
            current.push(c);
            if c == '/' && chars.peek() == Some(&'*') {
                current.push(chars.next().unwrap());
                block_comment_depth += 1;
            } else if c == '*' && chars.peek() == Some(&'/') {
                current.push(chars.next().unwrap());
                block_comment_depth -= 1;
            }
            continue;
        }
        if in_single {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            current.push(c);
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    current.push(chars.next().unwrap());
                } else {
                    in_double = false;
                }
            }
            continue;
        }

        if c == '-' && chars.peek() == Some(&'-') {
            current.push(c);
            current.push(chars.next().unwrap());
            in_line_comment = true;
        } else if c == '/' && chars.peek() == Some(&'*') {
            current.push(c);
            current.push(chars.next().unwrap());
            block_comment_depth = 1;
        } else if c == '\'' {
            current.push(c);
            in_single = true;
        } else if c == '"' {
            current.push(c);
            in_double = true;
        } else if c == ';' {
            if has_executable_sql(&current) {
                stmts.push(current.trim().to_string());
            }
            current.clear();
        } else {
            current.push(c);
        }
    }

    if has_executable_sql(&current) {
        stmts.push(current.trim().to_string());
    }
    stmts
}

fn has_executable_sql(s: &str) -> bool {
    let mut chars = s.chars().peekable();
    let mut in_line_comment = false;
    let mut block_depth: usize = 0;

    while let Some(c) = chars.next() {
        if in_line_comment {
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if block_depth > 0 {
            if c == '/' && chars.peek() == Some(&'*') {
                chars.next();
                block_depth += 1;
            } else if c == '*' && chars.peek() == Some(&'/') {
                chars.next();
                block_depth -= 1;
            }
            continue;
        }
        if c == '-' && chars.peek() == Some(&'-') {
            chars.next();
            in_line_comment = true;
            continue;
        }
        if c == '/' && chars.peek() == Some(&'*') {
            chars.next();
            block_depth = 1;
            continue;
        }
        if !c.is_whitespace() {
            return true;
        }
    }
    false
}

async fn run_query(
    State(state): State<AppState>,
    Json(req): Json<QueryRequest>,
) -> impl IntoResponse {
    let sql = req.sql.trim().to_string();
    if sql.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "กรุณาพิมพ์คำสั่ง SQL".into(),
            }),
        )
            .into_response();
    }

    let max_rows = req.max_rows.clamp(1, 50_000);
    let conn = state.conn.clone();

    let result = tokio::task::spawn_blocking(move || execute_duckdb(&conn, &sql, max_rows)).await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

fn execute_duckdb(
    conn_mutex: &Mutex<Connection>,
    sql: &str,
    max_rows: usize,
) -> Result<QueryResponse, String> {
    let stmts = split_sql_statements(sql);
    if stmts.is_empty() {
        return Err("ไม่พบคำสั่ง SQL ที่รันได้".to_string());
    }

    let start = Instant::now();
    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let total_stmts = stmts.len();
    for (idx, stmt_sql) in stmts.iter().take(total_stmts - 1).enumerate() {
        conn.execute_batch(stmt_sql)
            .map_err(|e| format!("คำสั่งที่ {}: {e}", idx + 1))?;
    }

    let last_sql = stmts.last().unwrap();
    let mut stmt = conn.prepare(last_sql).map_err(|e| {
        if total_stmts > 1 {
            format!("คำสั่งที่ {total_stmts}: {e}")
        } else {
            e.to_string()
        }
    })?;
    let mut rows_iter = stmt.query([]).map_err(|e| e.to_string())?;

    let col_count = rows_iter.as_ref().map(|s| s.column_count()).unwrap_or(0);
    let columns: Vec<String> = (0..col_count)
        .map(|i| {
            rows_iter
                .as_ref()
                .and_then(|s| s.column_name(i).ok())
                .map(|name| name.to_string())
                .unwrap_or_else(|| format!("col_{i}"))
        })
        .collect();

    let mut rows = Vec::new();
    let mut truncated = false;

    while let Some(row) = rows_iter.next().map_err(|e| e.to_string())? {
        if rows.len() >= max_rows {
            truncated = true;
            break;
        }
        let mut record = Vec::with_capacity(col_count);
        for i in 0..col_count {
            let val = match row.get_ref(i) {
                Ok(ValueRef::Null) => None,
                Ok(other) => Some(format_value_ref(other)),
                Err(_) => row
                    .get::<_, String>(i)
                    .ok()
                    .or_else(|| Some("<GEOMETRY: ใช้ ST_AsWKT(col)>".to_string())),
            };
            record.push(val);
        }
        rows.push(record);
    }

    Ok(QueryResponse {
        row_count: rows.len(),
        columns,
        rows,
        truncated,
        statements_executed: total_stmts,
        elapsed_ms: start.elapsed().as_millis(),
    })
}

async fn export_query(
    State(state): State<AppState>,
    Json(req): Json<ExportRequest>,
) -> impl IntoResponse {
    let stmts = split_sql_statements(&req.sql);
    if stmts.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "ไม่มีคำสั่ง SQL สำหรับ Export".into(),
            }),
        )
            .into_response();
    }

    let save_path = tokio::task::spawn_blocking(pick_save_path_native)
        .await
        .ok()
        .flatten();

    let Some(path) = save_path else {
        return (
            StatusCode::OK,
            Json(ExportResponse {
                cancelled: true,
                path: None,
                format_label: String::new(),
                elapsed_ms: 0,
            }),
        )
            .into_response();
    };

    let conn = state.conn.clone();
    let csv_bom = req.csv_bom;
    let path_for_exec = path.clone();

    let result = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        for stmt_sql in stmts.iter().take(stmts.len() - 1) {
            conn.execute_batch(stmt_sql).map_err(|e| e.to_string())?;
        }
        let target_sql = stmts.last().unwrap();

        let lower = path_for_exec.to_lowercase();
        let escaped_path = path_for_exec.replace('\'', "''");

        let format_label = if lower.ends_with(".parquet") {
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' (FORMAT PARQUET, COMPRESSION ZSTD);"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "Parquet (ZSTD)".to_string()
        } else if lower.ends_with(".geojson") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'GeoJSON');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "GeoJSON".to_string()
        } else if lower.ends_with(".kml") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'KML');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "KML (Google My Maps)".to_string()
        } else if lower.ends_with(".gpkg") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'GPKG');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "GeoPackage".to_string()
        } else if lower.ends_with(".shp") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "ESRI Shapefile".to_string()
        } else if csv_bom {
            let tmp_path = format!("{path_for_exec}.ducktmp.{}", std::process::id());
            let escaped_tmp = tmp_path.replace('\'', "''");
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_tmp}' (FORMAT CSV, HEADER, DELIMITER ',');"
            );
            if let Err(e) = conn.execute_batch(&copy_sql) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(e.to_string());
            }
            prepend_utf8_bom_streaming(&tmp_path, &path_for_exec)?;
            "CSV [UTF-8 BOM]".to_string()
        } else {
            let copy_sql = format!(
                "COPY ({target_sql}) TO '{escaped_path}' (FORMAT CSV, HEADER, DELIMITER ',');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "CSV".to_string()
        };

        Ok::<(String, u128), String>((format_label, start.elapsed().as_millis()))
    })
    .await;

    match result {
        Ok(Ok((format_label, elapsed_ms))) => (
            StatusCode::OK,
            Json(ExportResponse {
                cancelled: false,
                path: Some(path),
                format_label,
                elapsed_ms,
            }),
        )
            .into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

fn prepend_utf8_bom_streaming(src_path: &str, dst_path: &str) -> Result<(), String> {
    let res = (|| -> std::io::Result<()> {
        let src = File::open(src_path)?;
        let dst = File::create(dst_path)?;
        let mut reader = BufReader::with_capacity(256 * 1024, src);
        let mut writer = BufWriter::with_capacity(256 * 1024, dst);
        writer.write_all(&[0xEF, 0xBB, 0xBF])?;
        std::io::copy(&mut reader, &mut writer)?;
        writer.flush()?;
        Ok(())
    })();
    let _ = std::fs::remove_file(src_path);
    res.map_err(|e| format!("ไม่สามารถเขียนไฟล์ UTF-8 BOM ได้: {e}"))
}

fn format_value_ref(val: ValueRef<'_>) -> String {
    match val {
        ValueRef::Null => String::new(),
        ValueRef::Boolean(v) => v.to_string(),
        ValueRef::TinyInt(v) => v.to_string(),
        ValueRef::SmallInt(v) => v.to_string(),
        ValueRef::Int(v) => v.to_string(),
        ValueRef::BigInt(v) => v.to_string(),
        ValueRef::HugeInt(v) => v.to_string(),
        ValueRef::UTinyInt(v) => v.to_string(),
        ValueRef::USmallInt(v) => v.to_string(),
        ValueRef::UInt(v) => v.to_string(),
        ValueRef::UBigInt(v) => v.to_string(),
        ValueRef::Float(v) => v.to_string(),
        ValueRef::Double(v) => v.to_string(),
        ValueRef::Decimal(v) => v.to_string(),
        ValueRef::Text(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        ValueRef::Blob(bytes) => format!("<BLOB {} bytes>", bytes.len()),
        other => format!("{other:?}"),
    }
}

async fn cancel_query(State(state): State<AppState>) -> StatusCode {
    trigger_interrupt(&state);
    StatusCode::OK
}

async fn pick_files() -> Json<PickFilesResponse> {
    let paths = tokio::task::spawn_blocking(pick_csv_files_native)
        .await
        .unwrap_or_default();

    let escape_sql = |p: &str| p.replace('\'', "''");
    let suggested_sql = match paths.len() {
        0 => None,
        1 => Some(format!(
            "SELECT *\nFROM '{}'\nLIMIT 100;",
            escape_sql(&paths[0])
        )),
        _ => {
            let list = paths
                .iter()
                .map(|p| format!("  '{}'", escape_sql(p)))
                .collect::<Vec<_>>()
                .join(",\n");
            Some(format!(
                "SELECT *\nFROM read_csv([\n{list}\n], union_by_name = true, filename = '_source_file')\nLIMIT 100;"
            ))
        }
    };

    Json(PickFilesResponse {
        paths,
        suggested_sql,
    })
}

fn is_excel_path(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".xlsx")
        || lower.ends_with(".xls")
        || lower.ends_with(".xlsb")
        || lower.ends_with(".ods")
}

fn is_gis_path(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".shp")
        || lower.ends_with(".geojson")
        || lower.ends_with(".gpkg")
        || lower.ends_with(".kml")
        || lower.ends_with(".kmz")
        || lower.ends_with(".fgb")
        || lower.ends_with(".gml")
        || lower.ends_with(".tab")
}

fn build_preview_sql_for_object(conn: &Connection, name: &str) -> String {
    let escaped = name.replace('"', "\"\"");
    let mut geom_cols = Vec::new();
    if let Ok(mut stmt) = conn.prepare(&format!("DESCRIBE \"{escaped}\"")) {
        if let Ok(mut rows) = stmt.query([]) {
            while let Ok(Some(row)) = rows.next() {
                if let (Ok(col), Ok(dt)) = (row.get::<_, String>(0), row.get::<_, String>(1)) {
                    if dt.to_uppercase().contains("GEOMETRY") {
                        geom_cols.push(col);
                    }
                }
            }
        }
    }

    if geom_cols.is_empty() {
        format!("SELECT *\nFROM \"{escaped}\"\nLIMIT 100;")
    } else {
        let repls: Vec<String> = geom_cols
            .iter()
            .map(|c| {
                let ec = c.replace('"', "\"\"");
                format!("ST_AsWKT(\"{ec}\") AS \"{ec}\"")
            })
            .collect();
        format!(
            "SELECT * REPLACE ({})\nFROM \"{escaped}\"\nLIMIT 100;",
            repls.join(", ")
        )
    }
}

async fn create_views_from_files(State(state): State<AppState>) -> impl IntoResponse {
    let paths = tokio::task::spawn_blocking(pick_data_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return (
            StatusCode::OK,
            Json(CreateViewsResponse {
                created: vec![],
                suggested_sql: None,
                detail: None,
            }),
        )
            .into_response();
    }

    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let mut created = Vec::new();
        let mut excel_rows_total = 0usize;
        let mut gis_count = 0usize;

        for p in paths {
            if is_excel_path(&p) {
                let (tables, rows) = import_excel_workbook(&conn, &p)?;
                created.extend(tables);
                excel_rows_total += rows;
            } else if is_gis_path(&p) {
                ensure_spatial_loaded(&conn)?;
                let view_name = sanitize_view_name(&p);
                let escaped_view = view_name.replace('"', "\"\"");
                let escaped_path = p.replace('\'', "''");
                let sql = format!(
                    "CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM ST_Read('{escaped_path}');"
                );
                conn.execute_batch(&sql).map_err(|e| e.to_string())?;
                created.push(view_name);
                gis_count += 1;
            } else {
                let view_name = sanitize_view_name(&p);
                let escaped_view = view_name.replace('"', "\"\"");
                let escaped_path = p.replace('\'', "''");
                let sql =
                    format!("CREATE OR REPLACE VIEW \"{escaped_view}\" AS FROM '{escaped_path}';");
                conn.execute_batch(&sql).map_err(|e| e.to_string())?;
                created.push(view_name);
            }
        }

        let suggested_sql = created
            .first()
            .map(|v| build_preview_sql_for_object(&conn, v));

        let detail = if gis_count > 0 {
            Some(format!("โหลดไฟล์ GIS ({gis_count} เลเยอร์) ผ่าน ST_Read"))
        } else if excel_rows_total > 0 {
            Some(format!("นำเข้าข้อมูล Excel รวม {excel_rows_total} แถว"))
        } else {
            None
        };

        Ok::<CreateViewsResponse, String>(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn import_gis_files(State(state): State<AppState>) -> impl IntoResponse {
    let paths = tokio::task::spawn_blocking(pick_gis_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return (
            StatusCode::OK,
            Json(CreateViewsResponse {
                created: vec![],
                suggested_sql: None,
                detail: None,
            }),
        )
            .into_response();
    }

    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        ensure_spatial_loaded(&conn)?;

        let mut created = Vec::new();
        for p in paths {
            let view_name = sanitize_view_name(&p);
            let escaped_view = view_name.replace('"', "\"\"");
            let escaped_path = p.replace('\'', "''");
            let sql = format!(
                "CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM ST_Read('{escaped_path}');"
            );
            conn.execute_batch(&sql).map_err(|e| e.to_string())?;
            created.push(view_name);
        }

        let suggested_sql = created
            .first()
            .map(|v| build_preview_sql_for_object(&conn, v));
        let detail = Some(format!("โหลดไฟล์ GIS สำเร็จ ({} เลเยอร์)", created.len()));

        Ok::<CreateViewsResponse, String>(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn import_excel_files(State(state): State<AppState>) -> impl IntoResponse {
    let paths = tokio::task::spawn_blocking(pick_excel_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return (
            StatusCode::OK,
            Json(CreateViewsResponse {
                created: vec![],
                suggested_sql: None,
                detail: None,
            }),
        )
            .into_response();
    }

    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let mut created = Vec::new();
        let mut total_rows = 0usize;

        for p in paths {
            let (tables, rows) = import_excel_workbook(&conn, &p)?;
            created.extend(tables);
            total_rows += rows;
        }

        if created.is_empty() {
            return Err("ไม่พบชีตที่มีข้อมูลในไฟล์ Excel ที่เลือก".to_string());
        }

        let suggested_sql = created
            .first()
            .map(|t| format!("SELECT *\nFROM \"{}\"\nLIMIT 100;", t.replace('"', "\"\"")));
        let detail = Some(format!(
            "นำเข้า Excel {} ตาราง ({} แถว) ใน {} ms",
            created.len(),
            total_rows,
            start.elapsed().as_millis()
        ));

        Ok::<CreateViewsResponse, String>(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum InferredColType {
    Empty,
    Bool,
    BigInt,
    Double,
    Date,
    Timestamp,
    Varchar,
}

fn is_cell_blank(cell: &Data) -> bool {
    match cell {
        Data::Empty => true,
        Data::String(s) => s.trim().is_empty(),
        _ => false,
    }
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

fn excel_serial_to_iso(serial: f64) -> (String, bool) {
    if !serial.is_finite() {
        return (String::new(), false);
    }
    if serial < 0.0 {
        return (serial.to_string(), false);
    }
    if serial < 1.0 {
        let total_secs = (serial * 86_400.0).round() as u32;
        let h = total_secs / 3600;
        let m = (total_secs % 3600) / 60;
        let s = total_secs % 60;
        return (format!("{h:02}:{m:02}:{s:02}"), true);
    }

    let mut days = serial.floor() as i64;
    let frac = serial - (days as f64);
    let mut total_secs = (frac * 86_400.0).round() as i64;
    if total_secs >= 86_400 {
        days += 1;
        total_secs -= 86_400;
    }

    let unix_days = if days >= 61 {
        days - 25_569
    } else {
        days - 25_568
    };
    let (y, m, d) = civil_from_days(unix_days);

    if total_secs == 0 {
        (format!("{y:04}-{m:02}-{d:02}"), false)
    } else {
        let h = total_secs / 3600;
        let min = (total_secs % 3600) / 60;
        let s = total_secs % 60;
        (format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}"), true)
    }
}

fn cell_to_display_string(cell: &Data) -> String {
    match cell {
        Data::Empty => String::new(),
        Data::String(s) => s.clone(),
        Data::Int(i) => i.to_string(),
        Data::Float(f) => {
            if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e15 {
                format!("{f:.0}")
            } else {
                f.to_string()
            }
        }
        Data::Bool(b) => b.to_string(),
        Data::DateTime(dt) => excel_serial_to_iso(dt.as_f64()).0,
        Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        Data::Error(e) => format!("{e:?}"),
    }
}

fn infer_column_type(rows: &[&[Data]], col_idx: usize) -> InferredColType {
    let mut cur = InferredColType::Empty;

    for row in rows {
        let Some(cell) = row.get(col_idx) else {
            continue;
        };
        if is_cell_blank(cell) {
            continue;
        }

        let cell_kind = match cell {
            Data::Bool(_) => InferredColType::Bool,
            Data::Int(_) => InferredColType::BigInt,
            Data::Float(f) => {
                if !f.is_finite() {
                    InferredColType::Varchar
                } else if f.fract() == 0.0 && *f >= (i64::MIN as f64) && *f <= (i64::MAX as f64) {
                    InferredColType::BigInt
                } else {
                    InferredColType::Double
                }
            }
            Data::DateTime(dt) => {
                let s = dt.as_f64();
                if s >= 1.0 {
                    let (_, has_time) = excel_serial_to_iso(s);
                    if has_time {
                        InferredColType::Timestamp
                    } else {
                        InferredColType::Date
                    }
                } else {
                    InferredColType::Varchar
                }
            }
            _ => InferredColType::Varchar,
        };

        cur = match (cur, cell_kind) {
            (InferredColType::Empty, k) => k,
            (a, b) if a == b => a,
            (InferredColType::BigInt, InferredColType::Double)
            | (InferredColType::Double, InferredColType::BigInt) => InferredColType::Double,
            (InferredColType::Date, InferredColType::Timestamp)
            | (InferredColType::Timestamp, InferredColType::Date) => InferredColType::Timestamp,
            _ => InferredColType::Varchar,
        };

        if cur == InferredColType::Varchar {
            break;
        }
    }

    cur
}

fn import_excel_workbook(conn: &Connection, path: &str) -> Result<(Vec<String>, usize), String> {
    let mut workbook =
        open_workbook_auto(path).map_err(|e| format!("ไม่สามารถเปิดไฟล์ Excel ({path}): {e}"))?;
    let sheet_names = workbook.sheet_names().to_vec();
    let multi_sheet = sheet_names.len() > 1;
    let base_stem = sanitize_view_name(path);

    let mut created_tables = Vec::new();
    let mut total_rows = 0usize;

    for sheet_name in sheet_names {
        let Ok(range) = workbook.worksheet_range(&sheet_name) else {
            continue;
        };
        if range.is_empty() {
            continue;
        }

        let all_rows: Vec<&[Data]> = range.rows().collect();
        let Some(header_pos) = all_rows
            .iter()
            .position(|r| r.iter().any(|c| !is_cell_blank(c)))
        else {
            continue;
        };

        let header_row = all_rows[header_pos];
        let data_rows: Vec<&[Data]> = all_rows[header_pos + 1..]
            .iter()
            .copied()
            .filter(|r| r.iter().any(|c| !is_cell_blank(c)))
            .collect();

        let col_count = header_row
            .len()
            .max(data_rows.iter().map(|r| r.len()).max().unwrap_or(0));
        if col_count == 0 {
            continue;
        }

        let mut headers = Vec::with_capacity(col_count);
        let mut used_lower = HashSet::new();
        for i in 0..col_count {
            let raw = header_row
                .get(i)
                .map(cell_to_display_string)
                .unwrap_or_default();
            let base = raw.trim().replace(['\r', '\n'], " ");
            let base = if base.is_empty() {
                format!("col_{}", i + 1)
            } else {
                base
            };

            let mut candidate = base.clone();
            let mut suffix = 2usize;
            while !used_lower.insert(candidate.to_lowercase()) {
                candidate = format!("{base}_{suffix}");
                suffix += 1;
            }
            headers.push(candidate);
        }

        let col_types: Vec<InferredColType> = (0..col_count)
            .map(|i| infer_column_type(&data_rows, i))
            .collect();

        let table_name = if multi_sheet {
            let clean_sheet = sanitize_identifier(&sheet_name);
            format!("{base_stem}_{clean_sheet}")
        } else {
            base_stem.clone()
        };
        let escaped_table = table_name.replace('"', "\"\"");

        let col_defs: Vec<String> = headers
            .iter()
            .zip(col_types.iter())
            .map(|(name, ty)| {
                let esc_col = name.replace('"', "\"\"");
                let sql_ty = match ty {
                    InferredColType::Bool => "BOOLEAN",
                    InferredColType::BigInt => "BIGINT",
                    InferredColType::Double => "DOUBLE",
                    InferredColType::Empty
                    | InferredColType::Date
                    | InferredColType::Timestamp
                    | InferredColType::Varchar => "VARCHAR",
                };
                format!("\"{esc_col}\" {sql_ty}")
            })
            .collect();

        let create_sql = format!(
            "CREATE OR REPLACE TABLE \"{escaped_table}\" ({});",
            col_defs.join(", ")
        );
        conn.execute_batch(&create_sql)
            .map_err(|e| format!("สร้างตาราง {table_name} ไม่สำเร็จ: {e}"))?;

        {
            let mut app = conn
                .appender(&table_name)
                .map_err(|e| format!("เปิด Appender สำหรับ {table_name} ไม่สำเร็จ: {e}"))?;
            let mut row_vals: Vec<Value> = Vec::with_capacity(col_count);

            for row in &data_rows {
                row_vals.clear();
                for (i, ty) in col_types.iter().enumerate() {
                    let Some(cell) = row.get(i) else {
                        row_vals.push(Value::Null);
                        continue;
                    };
                    if is_cell_blank(cell) {
                        row_vals.push(Value::Null);
                        continue;
                    }

                    let v = match ty {
                        InferredColType::Bool => match cell {
                            Data::Bool(b) => Value::Boolean(*b),
                            _ => Value::Null,
                        },
                        InferredColType::BigInt => match cell {
                            Data::Int(n) => Value::BigInt(*n),
                            Data::Float(f) => Value::BigInt(*f as i64),
                            _ => Value::Null,
                        },
                        InferredColType::Double => match cell {
                            Data::Int(n) => Value::Double(*n as f64),
                            Data::Float(f) => Value::Double(*f),
                            _ => Value::Null,
                        },
                        InferredColType::Empty
                        | InferredColType::Date
                        | InferredColType::Timestamp
                        | InferredColType::Varchar => Value::Text(cell_to_display_string(cell)),
                    };
                    row_vals.push(v);
                }

                app.append_row(appender_params_from_iter(row_vals.iter()))
                    .map_err(|e| format!("เพิ่มแถวในตาราง {table_name} ไม่สำเร็จ: {e}"))?;
            }
            app.flush()
                .map_err(|e| format!("Flush ข้อมูลตาราง {table_name} ไม่สำเร็จ: {e}"))?;
        }

        for (name, ty) in headers.iter().zip(col_types.iter()) {
            let esc_col = name.replace('"', "\"\"");
            match ty {
                InferredColType::Date => {
                    let _ = conn.execute_batch(&format!(
                        "ALTER TABLE \"{escaped_table}\" ALTER COLUMN \"{esc_col}\" SET DATA TYPE DATE USING TRY_CAST(\"{esc_col}\" AS DATE);"
                    ));
                }
                InferredColType::Timestamp => {
                    let _ = conn.execute_batch(&format!(
                        "ALTER TABLE \"{escaped_table}\" ALTER COLUMN \"{esc_col}\" SET DATA TYPE TIMESTAMP USING TRY_CAST(\"{esc_col}\" AS TIMESTAMP);"
                    ));
                }
                _ => {}
            }
        }

        total_rows += data_rows.len();
        created_tables.push(table_name);
    }

    Ok((created_tables, total_rows))
}

async fn create_view_from_folder(State(state): State<AppState>) -> impl IntoResponse {
    let folder = tokio::task::spawn_blocking(pick_folder_native)
        .await
        .ok()
        .flatten();

    let Some(folder_path) = folder else {
        return (
            StatusCode::OK,
            Json(CreateViewsResponse {
                created: vec![],
                suggested_sql: None,
                detail: None,
            }),
        )
            .into_response();
    };

    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let mut csv_count = 0usize;
        let mut parquet_count = 0usize;
        let mut json_count = 0usize;
        let mut tsv_count = 0usize;

        let entries = std::fs::read_dir(&folder_path)
            .map_err(|e| format!("ไม่สามารถเปิดโฟลเดอร์ได้: {e}"))?;
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_file() {
                if let Some(ext) = p.extension().and_then(|s| s.to_str()) {
                    match ext.to_lowercase().as_str() {
                        "csv" => csv_count += 1,
                        "parquet" => parquet_count += 1,
                        "json" | "ndjson" => json_count += 1,
                        "tsv" => tsv_count += 1,
                        _ => {}
                    }
                }
            }
        }

        let escaped_dir = folder_path.trim_end_matches('/').replace('\'', "''");
        let build_read_expr = |fname_opt: Option<&str>| -> Result<(String, String), String> {
            let fname_clause = match fname_opt {
                Some(col) => format!(", filename = '{col}'"),
                None => String::new(),
            };
            if csv_count > 0 {
                Ok((
                    format!(
                        "read_csv('{escaped_dir}/*.csv', union_by_name = true{fname_clause})"
                    ),
                    format!("รวมไฟล์ .csv จำนวน {csv_count} ไฟล์"),
                ))
            } else if parquet_count > 0 {
                Ok((
                    format!(
                        "read_parquet('{escaped_dir}/*.parquet', union_by_name = true{fname_clause})"
                    ),
                    format!("รวมไฟล์ .parquet จำนวน {parquet_count} ไฟล์"),
                ))
            } else if tsv_count > 0 {
                Ok((
                    format!(
                        "read_csv('{escaped_dir}/*.tsv', delim = '\t', union_by_name = true{fname_clause})"
                    ),
                    format!("รวมไฟล์ .tsv จำนวน {tsv_count} ไฟล์"),
                ))
            } else if json_count > 0 {
                Ok((
                    format!(
                        "read_json_auto('{escaped_dir}/*.json', union_by_name = true{fname_clause})"
                    ),
                    format!("รวมไฟล์ .json จำนวน {json_count} ไฟล์"),
                ))
            } else {
                Err("ไม่พบไฟล์ .csv, .parquet, .tsv หรือ .json ในโฟลเดอร์ที่เลือก".to_string())
            }
        };

        let view_name = sanitize_view_name(&folder_path);
        let escaped_view = view_name.replace('"', "\"\"");

        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let candidates = [Some("_source_file"), Some("__duck_source_file__"), None];
        let mut detail = String::new();
        let mut last_err = String::new();
        let mut succeeded = false;

        for opt in candidates {
            let (read_expr, d) = build_read_expr(opt)?;
            let sql = format!(
                "CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM {read_expr};"
            );
            match conn.execute_batch(&sql) {
                Ok(()) => {
                    detail = d;
                    succeeded = true;
                    break;
                }
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("Option filename adds column") {
                        last_err = msg;
                        continue;
                    }
                    return Err(msg);
                }
            }
        }

        if !succeeded {
            return Err(last_err);
        }

        let suggested_sql = Some(format!(
            "SELECT *\nFROM \"{escaped_view}\"\nLIMIT 100;"
        ));
        Ok::<CreateViewsResponse, String>(CreateViewsResponse {
            created: vec![view_name],
            suggested_sql,
            detail: Some(detail),
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

fn is_valid_ident_char(c: char) -> bool {
    c.is_alphanumeric()
        || c == '_'
        || ('\u{0E01}'..='\u{0E3A}').contains(&c)
        || ('\u{0E40}'..='\u{0E5B}').contains(&c)
}

fn sanitize_identifier(raw: &str) -> String {
    let mut clean = String::with_capacity(raw.len());
    let mut prev_underscore = false;

    for c in raw.chars() {
        if is_valid_ident_char(c) {
            if c == '_' {
                if !prev_underscore && !clean.is_empty() {
                    clean.push('_');
                    prev_underscore = true;
                }
            } else {
                clean.push(c);
                prev_underscore = false;
            }
        } else if !prev_underscore && !clean.is_empty() {
            clean.push('_');
            prev_underscore = true;
        }
    }

    let trimmed = clean.trim_matches('_').to_string();
    let mut result = if trimmed.is_empty() {
        "dataset".to_string()
    } else {
        trimmed
    };

    if result.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        result.insert_str(0, "v_");
    }
    result
}

fn sanitize_view_name(file_path: &str) -> String {
    let trimmed = file_path.trim_end_matches(['/', '\\']);
    let stem = Path::new(trimmed)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("dataset");
    sanitize_identifier(stem)
}

async fn drop_object(
    State(state): State<AppState>,
    Json(req): Json<DropObjectRequest>,
) -> impl IntoResponse {
    let kind_sql = match req.kind.to_uppercase().as_str() {
        "TABLE" => "TABLE",
        "VIEW" => "VIEW",
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "ชนิดของ Object ไม่ถูกต้อง (รองรับเฉพาะ TABLE หรือ VIEW)".into(),
                }),
            )
                .into_response();
        }
    };

    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "ไม่ได้ระบุชื่อ Table หรือ View".into(),
            }),
        )
            .into_response();
    }

    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let escaped = name.replace('"', "\"\"");
        let sql = format!("DROP {kind_sql} IF EXISTS \"{escaped}\" CASCADE;");
        conn.execute_batch(&sql).map_err(|e| e.to_string())?;
        Ok::<usize, String>(1)
    })
    .await;

    match result {
        Ok(Ok(dropped)) => (StatusCode::OK, Json(DropResponse { dropped })).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn clear_all_objects(State(state): State<AppState>) -> impl IntoResponse {
    let conn = state.conn.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let mut views = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT view_name FROM duckdb_views() WHERE schema_name = 'main' AND NOT internal")
                .map_err(|e| e.to_string())?;
            let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                views.push(row.get::<_, String>(0).map_err(|e| e.to_string())?);
            }
        }

        let mut tables = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main' AND NOT internal")
                .map_err(|e| e.to_string())?;
            let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                tables.push(row.get::<_, String>(0).map_err(|e| e.to_string())?);
            }
        }

        for v in &views {
            let escaped = v.replace('"', "\"\"");
            conn.execute_batch(&format!("DROP VIEW IF EXISTS \"{escaped}\" CASCADE;"))
                .map_err(|e| e.to_string())?;
        }
        for t in &tables {
            let escaped = t.replace('"', "\"\"");
            conn.execute_batch(&format!("DROP TABLE IF EXISTS \"{escaped}\" CASCADE;"))
                .map_err(|e| e.to_string())?;
        }

        Ok::<usize, String>(views.len() + tables.len())
    })
    .await;

    match result {
        Ok(Ok(dropped)) => (StatusCode::OK, Json(DropResponse { dropped })).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn open_db_file(State(state): State<AppState>) -> impl IntoResponse {
    let picked = tokio::task::spawn_blocking(pick_db_file_native)
        .await
        .ok()
        .flatten();

    let Some(path) = picked else {
        let (db_label, db_path) = current_db_info(&state.db_path);
        return (
            StatusCode::OK,
            Json(DbActionResponse {
                cancelled: true,
                db_label,
                db_path,
                message: "ยกเลิกการเปิดไฟล์ฐานข้อมูล".into(),
            }),
        )
            .into_response();
    };

    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();

    let result = tokio::task::spawn_blocking(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let (_, existing_path) = current_db_info(&db_path_arc);
        if existing_path.as_deref() == Some(path.as_str()) {
            let (db_label, db_path) = current_db_info(&db_path_arc);
            return Ok::<DbActionResponse, String>(DbActionResponse {
                cancelled: false,
                db_label,
                db_path,
                message: "ไฟล์ฐานข้อมูลนี้ถูกเปิดใช้งานอยู่แล้ว".into(),
            });
        }

        let new_conn = Connection::open(&path).map_err(|e| e.to_string())?;
        init_connection(&new_conn);
        let new_interrupt = new_conn.interrupt_handle();
        *conn = new_conn;

        if let Ok(mut ig) = interrupt_arc.lock() {
            *ig = new_interrupt;
        }
        if let Ok(mut dp) = db_path_arc.lock() {
            *dp = Some(path.clone());
        }

        let (db_label, db_path) = current_db_info(&db_path_arc);
        Ok(DbActionResponse {
            cancelled: false,
            db_label,
            db_path,
            message: format!("เปิดฐานข้อมูลสำเร็จ: {path}"),
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn save_db_file(State(state): State<AppState>) -> impl IntoResponse {
    let picked = tokio::task::spawn_blocking(pick_save_db_path_native)
        .await
        .ok()
        .flatten();

    let Some(mut path) = picked else {
        let (db_label, db_path) = current_db_info(&state.db_path);
        return (
            StatusCode::OK,
            Json(DbActionResponse {
                cancelled: true,
                db_label,
                db_path,
                message: "ยกเลิกการบันทึกฐานข้อมูล".into(),
            }),
        )
            .into_response();
    };

    if !path.to_lowercase().ends_with(".duckdb") && !path.to_lowercase().ends_with(".db") {
        path.push_str(".duckdb");
    }

    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();

    let result = tokio::task::spawn_blocking(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let (_, existing_path) = current_db_info(&db_path_arc);
        if existing_path.as_deref() == Some(path.as_str()) {
            conn.execute_batch("CHECKPOINT;")
                .map_err(|e| e.to_string())?;
            let (db_label, db_path) = current_db_info(&db_path_arc);
            return Ok::<DbActionResponse, String>(DbActionResponse {
                cancelled: false,
                db_label,
                db_path,
                message: format!("บันทึก Checkpoint ลงไฟล์เดิมเรียบร้อย: {path}"),
            });
        }

        if Path::new(&path).exists() {
            std::fs::remove_file(&path).map_err(|e| format!("ไม่สามารถเขียนทับไฟล์ปลายทางได้: {e}"))?;
        }

        let current_db: String = conn
            .query_row("SELECT current_database()", [], |row| row.get(0))
            .unwrap_or_else(|_| "memory".to_string());
        let escaped_curr = current_db.replace('"', "\"\"");
        let escaped_path = path.replace('\'', "''");

        let copy_res = conn.execute_batch(&format!(
            "ATTACH '{escaped_path}' AS __save_target__;
             COPY FROM DATABASE \"{escaped_curr}\" TO __save_target__;
             DETACH __save_target__;"
        ));
        if let Err(e) = copy_res {
            let _ = conn.execute_batch("DETACH IF EXISTS __save_target__;");
            return Err(e.to_string());
        }

        let new_conn = Connection::open(&path).map_err(|e| e.to_string())?;
        init_connection(&new_conn);
        let new_interrupt = new_conn.interrupt_handle();
        *conn = new_conn;

        if let Ok(mut ig) = interrupt_arc.lock() {
            *ig = new_interrupt;
        }
        if let Ok(mut dp) = db_path_arc.lock() {
            *dp = Some(path.clone());
        }

        let (db_label, db_path) = current_db_info(&db_path_arc);
        Ok(DbActionResponse {
            cancelled: false,
            db_label,
            db_path,
            message: format!("บันทึกและสลับไปใช้งานฐานข้อมูล: {path}"),
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn reset_memory_db(State(state): State<AppState>) -> impl IntoResponse {
    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();

    let result = tokio::task::spawn_blocking(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let new_conn = Connection::open_in_memory().map_err(|e| e.to_string())?;
        init_connection(&new_conn);
        let new_interrupt = new_conn.interrupt_handle();
        *conn = new_conn;

        if let Ok(mut ig) = interrupt_arc.lock() {
            *ig = new_interrupt;
        }
        if let Ok(mut dp) = db_path_arc.lock() {
            *dp = None;
        }

        Ok::<DbActionResponse, String>(DbActionResponse {
            cancelled: false,
            db_label: ":memory:".into(),
            db_path: None,
            message: "สลับกลับไปใช้ฐานข้อมูล :memory: ใหม่เรียบร้อย".into(),
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn open_sql_file() -> impl IntoResponse {
    let picked = tokio::task::spawn_blocking(pick_sql_file_native)
        .await
        .ok()
        .flatten();

    let Some(path) = picked else {
        return (
            StatusCode::OK,
            Json(OpenSqlResponse {
                cancelled: true,
                path: None,
                filename: None,
                content: None,
            }),
        )
            .into_response();
    };

    let path_clone = path.clone();
    let read_res = tokio::task::spawn_blocking(move || {
        let raw =
            std::fs::read_to_string(&path_clone).map_err(|e| format!("อ่านไฟล์ SQL ไม่สำเร็จ: {e}"))?;
        let clean = raw.strip_prefix('\u{FEFF}').unwrap_or(&raw).to_string();
        let filename = Path::new(&path_clone)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("query.sql")
            .to_string();
        Ok::<(String, String), String>((filename, clean))
    })
    .await;

    match read_res {
        Ok(Ok((filename, content))) => (
            StatusCode::OK,
            Json(OpenSqlResponse {
                cancelled: false,
                path: Some(path),
                filename: Some(filename),
                content: Some(content),
            }),
        )
            .into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn save_sql_file(Json(req): Json<SaveSqlRequest>) -> impl IntoResponse {
    let default_name = req
        .suggested_name
        .as_deref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.to_lowercase().ends_with(".sql") {
                s.to_string()
            } else {
                format!("{s}.sql")
            }
        })
        .unwrap_or_else(|| "query.sql".to_string());

    let picked = tokio::task::spawn_blocking(move || pick_save_sql_path_native(&default_name))
        .await
        .ok()
        .flatten();

    let Some(mut path) = picked else {
        return (
            StatusCode::OK,
            Json(SaveSqlResponse {
                cancelled: true,
                path: None,
                filename: None,
            }),
        )
            .into_response();
    };

    if !path.to_lowercase().ends_with(".sql") && !path.to_lowercase().ends_with(".txt") {
        path.push_str(".sql");
    }

    let path_clone = path.clone();
    let content = req.content;
    let write_res = tokio::task::spawn_blocking(move || {
        std::fs::write(&path_clone, content.as_bytes())
            .map_err(|e| format!("บันทึกไฟล์ SQL ไม่สำเร็จ: {e}"))?;
        let filename = Path::new(&path_clone)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("query.sql")
            .to_string();
        Ok::<String, String>(filename)
    })
    .await;

    match write_res {
        Ok(Ok(filename)) => (
            StatusCode::OK,
            Json(SaveSqlResponse {
                cancelled: false,
                path: Some(path),
                filename: Some(filename),
            }),
        )
            .into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: e })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Worker error: {e}"),
            }),
        )
            .into_response(),
    }
}

#[cfg(target_os = "windows")]
mod win_topmost {
    use raw_window_handle::{
        DisplayHandle, HandleError, HasDisplayHandle, HasWindowHandle, RawDisplayHandle,
        RawWindowHandle, Win32WindowHandle, WindowHandle, WindowsDisplayHandle,
    };
    use std::{ffi::c_void, num::NonZeroIsize};

    const WS_EX_TOPMOST: u32 = 0x0000_0008;
    const WS_EX_TOOLWINDOW: u32 = 0x0000_0080;
    const WS_POPUP: u32 = 0x8000_0000;
    const WS_VISIBLE: u32 = 0x1000_0000;
    const SM_CXSCREEN: i32 = 0;
    const SM_CYSCREEN: i32 = 1;

    #[link(name = "user32")]
    unsafe extern "system" {
        fn CreateWindowExW(
            ex_style: u32,
            class_name: *const u16,
            window_name: *const u16,
            style: u32,
            x: i32,
            y: i32,
            width: i32,
            height: i32,
            parent: isize,
            menu: isize,
            instance: isize,
            param: *mut c_void,
        ) -> isize;
        fn DestroyWindow(hwnd: isize) -> i32;
        fn SetForegroundWindow(hwnd: isize) -> i32;
        fn GetSystemMetrics(index: i32) -> i32;
    }

    pub struct TopmostOwner {
        hwnd: NonZeroIsize,
    }

    impl TopmostOwner {
        pub fn new() -> Option<Self> {
            let class_name: [u16; 7] = [
                b'S' as u16,
                b'T' as u16,
                b'A' as u16,
                b'T' as u16,
                b'I' as u16,
                b'C' as u16,
                0,
            ];
            let title: [u16; 1] = [0];

            let hwnd = unsafe {
                let cx = GetSystemMetrics(SM_CXSCREEN) / 2;
                let cy = GetSystemMetrics(SM_CYSCREEN) / 2;
                let h = CreateWindowExW(
                    WS_EX_TOPMOST | WS_EX_TOOLWINDOW,
                    class_name.as_ptr(),
                    title.as_ptr(),
                    WS_POPUP | WS_VISIBLE,
                    cx,
                    cy,
                    0,
                    0,
                    0,
                    0,
                    0,
                    std::ptr::null_mut(),
                );
                if h != 0 {
                    SetForegroundWindow(h);
                }
                h
            };

            NonZeroIsize::new(hwnd).map(|hwnd| Self { hwnd })
        }
    }

    impl HasWindowHandle for TopmostOwner {
        fn window_handle(&self) -> Result<WindowHandle<'_>, HandleError> {
            let handle = Win32WindowHandle::new(self.hwnd);
            Ok(unsafe { WindowHandle::borrow_raw(RawWindowHandle::Win32(handle)) })
        }
    }

    impl HasDisplayHandle for TopmostOwner {
        fn display_handle(&self) -> Result<DisplayHandle<'_>, HandleError> {
            let handle = WindowsDisplayHandle::new();
            Ok(unsafe { DisplayHandle::borrow_raw(RawDisplayHandle::Windows(handle)) })
        }
    }

    impl Drop for TopmostOwner {
        fn drop(&mut self) {
            unsafe {
                DestroyWindow(self.hwnd.get());
            }
        }
    }
}

fn pick_csv_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            set theFiles to choose file of type {"public.comma-separated-values-text", "csv", "parquet", "json"} with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
        "#;
        if let Ok(out) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
        {
            if out.status.success() {
                return String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(|l| l.to_string())
                    .collect();
            }
        }
        vec![]
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog =
            rfd::FileDialog::new().add_filter("Data Files", &["csv", "tsv", "parquet", "json"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_files()
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .collect()
    }
}

fn pick_data_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            set theFiles to choose file with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
        "#;
        if let Ok(out) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
        {
            if out.status.success() {
                return String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(|l| l.to_string())
                    .collect();
            }
        }
        vec![]
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new()
            .add_filter(
                "All Supported Data / Excel / GIS",
                &[
                    "csv", "tsv", "parquet", "json", "xlsx", "xls", "xlsb", "ods", "shp",
                    "geojson", "gpkg", "kml", "kmz", "fgb",
                ],
            )
            .add_filter("CSV / Parquet / JSON", &["csv", "tsv", "parquet", "json"])
            .add_filter("Excel Files", &["xlsx", "xls", "xlsb", "ods"])
            .add_filter(
                "GIS Vector Files",
                &["shp", "geojson", "gpkg", "kml", "kmz", "fgb", "gml", "tab"],
            );

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_files()
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .collect()
    }
}

fn pick_gis_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            set theFiles to choose file with prompt "เลือกไฟล์ GIS (.shp, .geojson, .gpkg, .kml)" with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
        "#;
        if let Ok(out) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
        {
            if out.status.success() {
                return String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(|l| l.to_string())
                    .collect();
            }
        }
        vec![]
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new()
            .add_filter(
                "GIS Vector Files",
                &["shp", "geojson", "gpkg", "kml", "kmz", "fgb", "gml", "tab"],
            )
            .add_filter("ESRI Shapefile", &["shp"])
            .add_filter("GeoJSON / KML", &["geojson", "kml", "kmz"])
            .add_filter("GeoPackage", &["gpkg"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_files()
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .collect()
    }
}

fn pick_excel_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            set theFiles to choose file of type {"org.openxmlformats.spreadsheetml.sheet", "com.microsoft.excel.xls", "xlsx", "xls", "xlsb", "ods"} with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
        "#;
        if let Ok(out) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
        {
            if out.status.success() {
                return String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(|l| l.to_string())
                    .collect();
            }
        }
        vec![]
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog =
            rfd::FileDialog::new().add_filter("Excel Files", &["xlsx", "xls", "xlsb", "ods"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_files()
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .collect()
    }
}

fn pick_folder_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let script =
            r#"POSIX path of (choose folder with prompt "เลือกโฟลเดอร์ที่เก็บไฟล์ CSV / Parquet")"#;
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout)
            .trim()
            .trim_end_matches('/')
            .to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new();

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_folder()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

fn pick_save_path_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            POSIX path of (choose file name with prompt "Export (.csv, .parquet, .geojson, .kml, .gpkg, .shp)" default name "export.csv")
        "#;
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new()
            .set_file_name("export.csv")
            .add_filter("CSV File", &["csv"])
            .add_filter("Parquet File (ZSTD)", &["parquet"])
            .add_filter("KML File (Google My Maps)", &["kml"])
            .add_filter("GeoJSON File", &["geojson"])
            .add_filter("GeoPackage", &["gpkg"])
            .add_filter("ESRI Shapefile", &["shp"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .save_file()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

fn pick_db_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let script =
            r#"POSIX path of (choose file with prompt "เปิดไฟล์ DuckDB Database (.duckdb)")"#;
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new().add_filter("DuckDB Database", &["duckdb", "db"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_file()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

fn pick_save_db_path_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"
            POSIX path of (choose file name with prompt "บันทึก DuckDB Database (.duckdb)" default name "workspace.duckdb")
        "#;
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new()
            .set_file_name("workspace.duckdb")
            .add_filter("DuckDB Database", &["duckdb", "db"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .save_file()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

fn pick_sql_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let script = r#"POSIX path of (choose file of type {"sql", "public.plain-text", "txt"} with prompt "เปิดไฟล์ SQL")"#;
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new().add_filter("SQL Files", &["sql", "txt"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .pick_file()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

fn pick_save_sql_path_native(default_name: &str) -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let escaped = default_name.replace('"', "\\\"");
        let script = format!(
            r#"POSIX path of (choose file name with prompt "บันทึกไฟล์ SQL (.sql)" default name "{escaped}")"#
        );
        let out = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if p.is_empty() { None } else { Some(p) }
    }

    #[cfg(not(target_os = "macos"))]
    {
        #[cfg(target_os = "windows")]
        let _owner = win_topmost::TopmostOwner::new();

        let mut dialog = rfd::FileDialog::new()
            .set_file_name(default_name)
            .add_filter("SQL File", &["sql"]);

        #[cfg(target_os = "windows")]
        if let Some(ref owner) = _owner {
            dialog = dialog.set_parent(owner);
        }

        dialog
            .save_file()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }
}

struct ClientGuard {
    state: AppState,
}

impl ClientGuard {
    fn new(state: AppState) -> Self {
        state.active_clients.fetch_add(1, Ordering::SeqCst);
        Self { state }
    }
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        let prev = self.state.active_clients.fetch_sub(1, Ordering::SeqCst);
        if prev == 1 && !*self.state.shutdown_tx.borrow() {
            let state = self.state.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if state.active_clients.load(Ordering::SeqCst) == 0 {
                    trigger_interrupt(&state);
                    let _ = state.shutdown_tx.send(true);
                }
            });
        }
    }
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    let _guard = ClientGuard::new(state.clone());
    let mut rx = state.shutdown_tx.subscribe();

    let server_shutdown = loop {
        if *rx.borrow_and_update() {
            break true;
        }
        tokio::select! {
            res = rx.changed() => {
                if res.is_err() || *rx.borrow_and_update() {
                    break true;
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break false,
                    Some(Ok(_)) => {}
                }
            }
        }
    };

    if server_shutdown {
        let _ = socket.send(Message::Close(None)).await;
    }
}

async fn shutdown_server(State(state): State<AppState>) -> StatusCode {
    trigger_interrupt(&state);
    let _ = state.shutdown_tx.send(true);
    StatusCode::OK
}
