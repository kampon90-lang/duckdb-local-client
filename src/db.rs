use duckdb::{Connection, types::ValueRef};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::Instant,
};
use tokio::sync::broadcast;

use crate::{
    format::{GEOMETRY_HINT, format_value_ref, prepare_display_sql_and_types, value_ref_sql_type},
    spatial::{get_spatial_status, try_load_spatial_offline},
    sql::{can_wrap_as_subquery, sanitize_identifier, split_sql_statements, sql_preview_line},
    state::{AppState, ResourceConfig, current_db_info},
    types::{
        AttachedDbInfo, ColumnProfileResponse, CountRowsResponse, CsvPreviewResponse,
        CsvWizardRequest, ExplainNode, ExplainResponse, QueryResponse, ResourceStatusResponse,
        SchemaColumn, SchemaDiffItem, SchemaObject, SchemaResponse, StepLogEntry, TableDiffRequest,
        TableDiffResponse, TopValueEntry,
    },
};

pub fn apply_resource_config(conn: &Connection, cfg: &ResourceConfig) -> Result<(), String> {
    match cfg
        .memory_limit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(limit) => {
            let escaped = limit.replace('\'', "''");
            conn.execute_batch(&format!("SET memory_limit = '{escaped}';"))
                .map_err(|e| format!("ตั้งค่า memory_limit ไม่สำเร็จ: {e}"))?;
        }
        None => {
            let _ = conn.execute_batch("RESET memory_limit;");
        }
    }

    match cfg
        .temp_directory
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(dir) => {
            let escaped = dir.replace('\'', "''");
            conn.execute_batch(&format!("SET temp_directory = '{escaped}';"))
                .map_err(|e| format!("ตั้งค่า temp_directory ไม่สำเร็จ: {e}"))?;
        }
        None => {
            let _ = conn.execute_batch("RESET temp_directory;");
        }
    }

    match cfg.threads {
        Some(t) if (1..=256).contains(&t) => {
            conn.execute_batch(&format!("SET threads = {t};"))
                .map_err(|e| format!("ตั้งค่า threads ไม่สำเร็จ: {e}"))?;
        }
        Some(_) => {
            return Err("จำนวน threads ต้องอยู่ระหว่าง 1 ถึง 256".into());
        }
        None => {
            let _ = conn.execute_batch("RESET threads;");
        }
    }

    Ok(())
}

pub fn init_connection(conn: &Connection, resource_cfg: &Mutex<ResourceConfig>) {
    // โหลดอัตโนมัติเฉพาะจากไฟล์พกพาหรือแคชในเครื่อง (ไม่ต่อเน็ตตอนเปิดโปรแกรม)
    let _ = try_load_spatial_offline(conn);
    if let Ok(cfg) = resource_cfg.lock() {
        let _ = apply_resource_config(conn, &cfg);
    }
}

pub fn fetch_schema(state: &AppState) -> Result<SchemaResponse, String> {
    let conn = state
        .meta_conn
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Metadata Connection ได้".to_string())?;

    let (db_label, db_path) = current_db_info(&state.db_path);
    let (spatial_loaded, spatial_path) = get_spatial_status(&conn);

    let threads: String = conn
        .query_row("SELECT current_setting('threads')::VARCHAR", [], |row| {
            row.get(0)
        })
        .unwrap_or_else(|_| "auto".to_string());

    let primary_db: String = conn
        .query_row("SELECT current_database()", [], |row| row.get(0))
        .unwrap_or_else(|_| "memory".to_string());

    let mut attached_dbs: Vec<AttachedDbInfo> = Vec::new();
    if let Ok(mut db_stmt) = conn.prepare(
        "SELECT database_name, path, readonly, type
         FROM duckdb_databases()
         WHERE NOT internal
         ORDER BY database_name",
    ) {
        if let Ok(mut db_rows) = db_stmt.query([]) {
            while let Ok(Some(row)) = db_rows.next() {
                let name: String = row.get(0).unwrap_or_default();
                if name.is_empty()
                    || name.eq_ignore_ascii_case(&primary_db)
                    || name.eq_ignore_ascii_case("system")
                    || name.eq_ignore_ascii_case("temp")
                {
                    continue;
                }
                let path: Option<String> = row
                    .get::<_, Option<String>>(1)
                    .ok()
                    .flatten()
                    .filter(|s| !s.is_empty());
                let read_only: bool = row.get(2).unwrap_or(false);
                let db_type: String = row.get(3).unwrap_or_else(|_| "duckdb".to_string());
                attached_dbs.push(AttachedDbInfo {
                    name,
                    path,
                    read_only,
                    db_type,
                });
            }
        }
    }

    let mut obj_stmt = conn
        .prepare(
            "SELECT database_name, table_name AS name, 'TABLE' AS kind
             FROM duckdb_tables()
             WHERE schema_name = 'main' AND NOT internal
             UNION ALL
             SELECT database_name, view_name AS name, 'VIEW' AS kind
             FROM duckdb_views()
             WHERE schema_name = 'main' AND NOT internal
             ORDER BY database_name, kind, name",
        )
        .map_err(|e| e.to_string())?;

    let mut raw_objects: Vec<(String, String, String)> = Vec::new();
    let mut obj_rows = obj_stmt.query([]).map_err(|e| e.to_string())?;
    while let Some(row) = obj_rows.next().map_err(|e| e.to_string())? {
        let db_name: String = row.get(0).map_err(|e| e.to_string())?;
        let name: String = row.get(1).map_err(|e| e.to_string())?;
        let kind: String = row.get(2).map_err(|e| e.to_string())?;
        raw_objects.push((db_name, name, kind));
    }

    let mut cols_by_key: BTreeMap<(String, String), Vec<SchemaColumn>> = BTreeMap::new();
    if let Ok(mut col_stmt) = conn.prepare(
        "SELECT database_name, table_name, column_name, data_type
         FROM duckdb_columns()
         WHERE schema_name = 'main' AND NOT internal
         ORDER BY database_name, table_name, column_index",
    ) {
        if let Ok(mut col_rows) = col_stmt.query([]) {
            while let Ok(Some(row)) = col_rows.next() {
                if let (Ok(db_n), Ok(t), Ok(c), Ok(dt)) = (
                    row.get::<_, String>(0),
                    row.get::<_, String>(1),
                    row.get::<_, String>(2),
                    row.get::<_, String>(3),
                ) {
                    cols_by_key
                        .entry((db_n, t))
                        .or_default()
                        .push(SchemaColumn {
                            name: c,
                            data_type: dt,
                        });
                }
            }
        }
    }

    let mut objects = Vec::with_capacity(raw_objects.len());
    for (db_name, name, kind) in raw_objects {
        let is_primary = db_name.eq_ignore_ascii_case(&primary_db);
        let mut columns = cols_by_key
            .remove(&(db_name.clone(), name.clone()))
            .unwrap_or_default();

        if columns.is_empty() {
            let esc_name = name.replace('"', "\"\"");
            let desc_target = if is_primary {
                format!("\"{esc_name}\"")
            } else {
                let esc_db = db_name.replace('"', "\"\"");
                format!("\"{esc_db}\".\"{esc_name}\"")
            };
            if let Ok(mut d_stmt) = conn.prepare(&format!("DESCRIBE {desc_target}")) {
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
            database: if is_primary {
                "main".to_string()
            } else {
                db_name
            },
            name,
            kind,
            columns,
        });
    }

    objects.sort_by(|a, b| {
        let pa = a.database != "main";
        let pb = b.database != "main";
        pa.cmp(&pb)
            .then_with(|| a.database.cmp(&b.database))
            .then_with(|| a.kind.cmp(&b.kind))
            .then_with(|| a.name.cmp(&b.name))
    });

    Ok(SchemaResponse {
        threads,
        db_label,
        db_path,
        spatial_loaded,
        spatial_path,
        using_fallback_port: state.using_fallback_port,
        port: state.bound_port,
        shutdown_grace_secs: state.shutdown_grace_secs,
        attached_dbs,
        objects,
    })
}

fn broadcast_progress(
    tx: Option<&broadcast::Sender<String>>,
    phase: &str,
    step: usize,
    total_steps: usize,
    sql_preview: &str,
    elapsed_ms: u128,
    row_count: Option<usize>,
) {
    if let Some(sender) = tx {
        let payload = serde_json::json!({
            "type": "query_progress",
            "phase": phase,
            "step": step,
            "total_steps": total_steps,
            "sql_preview": sql_preview,
            "elapsed_ms": elapsed_ms,
            "row_count": row_count,
        });
        let _ = sender.send(payload.to_string());
    }
}

pub fn execute_duckdb(
    conn_mutex: &Mutex<Connection>,
    sql: &str,
    max_rows: usize,
    ws_events_tx: Option<&broadcast::Sender<String>>,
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
    let mut step_logs: Vec<StepLogEntry> = Vec::with_capacity(total_stmts);

    for (idx, stmt_sql) in stmts.iter().take(total_stmts - 1).enumerate() {
        let step_num = idx + 1;
        let preview = sql_preview_line(stmt_sql, 96);
        let step_start = Instant::now();
        broadcast_progress(
            ws_events_tx,
            "step_start",
            step_num,
            total_stmts,
            &preview,
            start.elapsed().as_millis(),
            None,
        );

        if let Err(e) = conn.execute_batch(stmt_sql) {
            let err_msg = format!("คำสั่งที่ {step_num}: {e}");
            broadcast_progress(
                ws_events_tx,
                "error",
                step_num,
                total_stmts,
                &preview,
                start.elapsed().as_millis(),
                None,
            );
            return Err(err_msg);
        }

        let step_ms = step_start.elapsed().as_millis();
        step_logs.push(StepLogEntry {
            step: step_num,
            sql_preview: preview.clone(),
            status: "ok".to_string(),
            elapsed_ms: step_ms,
            row_count: None,
            error: None,
        });
        broadcast_progress(
            ws_events_tx,
            "step_done",
            step_num,
            total_stmts,
            &preview,
            start.elapsed().as_millis(),
            None,
        );
    }

    let last_sql = stmts.last().unwrap();
    let last_preview = sql_preview_line(last_sql, 96);
    let last_start = Instant::now();
    broadcast_progress(
        ws_events_tx,
        "step_start",
        total_stmts,
        total_stmts,
        &last_preview,
        start.elapsed().as_millis(),
        None,
    );

    let (exec_sql, described_types) = prepare_display_sql_and_types(&conn, last_sql);
    let mut stmt = conn.prepare(&exec_sql).map_err(|e| {
        broadcast_progress(
            ws_events_tx,
            "error",
            total_stmts,
            total_stmts,
            &last_preview,
            start.elapsed().as_millis(),
            None,
        );
        if total_stmts > 1 {
            format!("คำสั่งที่ {total_stmts}: {e}")
        } else {
            e.to_string()
        }
    })?;
    let mut rows_iter = stmt.query([]).map_err(|e| {
        broadcast_progress(
            ws_events_tx,
            "error",
            total_stmts,
            total_stmts,
            &last_preview,
            start.elapsed().as_millis(),
            None,
        );
        e.to_string()
    })?;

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

    let mut column_types: Vec<String> = if described_types.len() == col_count {
        described_types
    } else {
        vec![String::new(); col_count]
    };

    let mut rows = Vec::with_capacity(max_rows.min(1024));
    let mut truncated = false;

    while let Some(row) = rows_iter.next().map_err(|e| e.to_string())? {
        if rows.len() == max_rows {
            truncated = true;
            break;
        }
        let mut record = Vec::with_capacity(col_count);
        for (i, col_type) in column_types.iter_mut().enumerate() {
            let val = match row.get_ref(i) {
                Ok(ValueRef::Null) => None,
                Ok(other) => {
                    if col_type.is_empty() {
                        col_type.push_str(value_ref_sql_type(&other).unwrap_or(""));
                    }
                    Some(format_value_ref(other))
                }
                Err(_) => row
                    .get::<_, String>(i)
                    .ok()
                    .or_else(|| Some(GEOMETRY_HINT.to_string())),
            };
            record.push(val);
        }
        rows.push(record);
    }

    let row_count = rows.len();
    let total_row_count = if truncated { None } else { Some(row_count) };
    let last_ms = last_start.elapsed().as_millis();

    step_logs.push(StepLogEntry {
        step: total_stmts,
        sql_preview: last_preview.clone(),
        status: "ok".to_string(),
        elapsed_ms: last_ms,
        row_count: Some(row_count),
        error: None,
    });
    broadcast_progress(
        ws_events_tx,
        "done",
        total_stmts,
        total_stmts,
        &last_preview,
        start.elapsed().as_millis(),
        Some(row_count),
    );

    Ok(QueryResponse {
        row_count,
        total_row_count,
        col_count,
        columns,
        column_types,
        rows,
        truncated,
        statements_executed: total_stmts,
        elapsed_ms: start.elapsed().as_millis(),
        step_logs,
    })
}

pub fn count_query_rows(
    conn_mutex: &Mutex<Connection>,
    sql: &str,
) -> Result<CountRowsResponse, String> {
    let stmts = split_sql_statements(sql);
    let Some(last_sql) = stmts.last() else {
        return Err("ไม่พบคำสั่ง SQL สำหรับนับจำนวนแถว".to_string());
    };
    let trimmed = last_sql.trim().trim_end_matches(';').trim();
    if !can_wrap_as_subquery(trimmed) {
        return Err("คำสั่งนี้ไม่รองรับการนับแถวอัตโนมัติ (รองรับเฉพาะ SELECT / WITH / FROM)".into());
    }

    let start = Instant::now();
    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let count_sql = format!("SELECT COUNT(*)::BIGINT FROM (\n{trimmed}\n) AS __duck_ui_cnt__");
    let total_row_count: i64 = conn
        .query_row(&count_sql, [], |row| row.get(0))
        .map_err(|e| format!("นับจำนวนแถวไม่สำเร็จ: {e}"))?;

    Ok(CountRowsResponse {
        total_row_count,
        elapsed_ms: start.elapsed().as_millis(),
    })
}

// --- EXPLAIN ANALYZE Query Profiler ---

fn flatten_explain_json(
    val: &serde_json::Value,
    depth: usize,
    total_ms: f64,
    out: &mut Vec<ExplainNode>,
) {
    let Some(obj) = val.as_object() else {
        return;
    };

    let name = obj
        .get("operator_name")
        .or_else(|| obj.get("operator_type"))
        .or_else(|| obj.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("OPERATOR")
        .trim()
        .to_string();

    let timing_sec = obj
        .get("operator_timing")
        .or_else(|| obj.get("timing"))
        .or_else(|| obj.get("latency"))
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);
    let timing_ms = timing_sec * 1000.0;

    let cardinality = obj
        .get("operator_cardinality")
        .or_else(|| obj.get("cardinality"))
        .or_else(|| obj.get("rows_returned"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);

    let extra = match obj.get("extra_info") {
        Some(serde_json::Value::String(s)) => s.replace('\n', " • "),
        Some(serde_json::Value::Object(m)) => m
            .iter()
            .take(4)
            .map(|(k, v)| {
                let vs = match v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                format!("{k}: {vs}")
            })
            .collect::<Vec<_>>()
            .join(" | "),
        _ => String::new(),
    };

    let pct = if total_ms > 0.0001 {
        ((timing_ms / total_ms) * 100.0).clamp(0.0, 100.0)
    } else {
        0.0
    };

    let is_real_op = obj.contains_key("operator_name")
        || obj.contains_key("operator_type")
        || obj.contains_key("name");
    let next_depth = if is_real_op {
        out.push(ExplainNode {
            name,
            timing_ms,
            pct,
            cardinality,
            depth,
            extra,
        });
        depth + 1
    } else {
        depth
    };

    if let Some(children) = obj.get("children").and_then(|v| v.as_array()) {
        for child in children {
            flatten_explain_json(child, next_depth, total_ms, out);
        }
    }
}

pub fn explain_query(conn_mutex: &Mutex<Connection>, sql: &str) -> Result<ExplainResponse, String> {
    let stmts = split_sql_statements(sql);
    let Some(last_sql) = stmts.last() else {
        return Err("ไม่พบคำสั่ง SQL สำหรับวิเคราะห์แผนการทำงาน".to_string());
    };
    let trimmed = last_sql.trim().trim_end_matches(';').trim();
    if !can_wrap_as_subquery(trimmed) {
        return Err(
            "Query Profiler รองรับเฉพาะคำสั่ง SELECT / WITH / FROM / PIVOT / UNPIVOT เท่านั้น".into(),
        );
    }

    let start = Instant::now();
    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let mut raw_text = String::new();
    if let Ok(mut stmt) = conn.prepare(&format!("EXPLAIN ANALYZE {trimmed}")) {
        if let Ok(mut rows) = stmt.query([]) {
            while let Ok(Some(row)) = rows.next() {
                if let Ok(val) = row.get::<_, String>(1) {
                    if !raw_text.is_empty() {
                        raw_text.push('\n');
                    }
                    raw_text.push_str(&val);
                }
            }
        }
    }

    let mut nodes: Vec<ExplainNode> = Vec::new();
    let mut total_ms: f64 = 0.0;

    if let Ok(mut stmt) = conn.prepare(&format!("EXPLAIN (ANALYZE, FORMAT JSON) {trimmed}")) {
        if let Ok(mut rows) = stmt.query([]) {
            while let Ok(Some(row)) = rows.next() {
                if let Ok(json_str) = row.get::<_, String>(1) {
                    if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&json_str) {
                        let root_sec = parsed
                            .get("latency")
                            .or_else(|| parsed.get("cpu_time"))
                            .or_else(|| parsed.get("timing"))
                            .and_then(|v| v.as_f64())
                            .unwrap_or(0.0);
                        total_ms = root_sec * 1000.0;
                        flatten_explain_json(&parsed, 0, total_ms, &mut nodes);
                        if total_ms <= 0.0001 {
                            total_ms = nodes.iter().map(|n| n.timing_ms).sum();
                            if total_ms > 0.0001 {
                                for node in &mut nodes {
                                    node.pct =
                                        ((node.timing_ms / total_ms) * 100.0).clamp(0.0, 100.0);
                                }
                            }
                        }
                        if raw_text.is_empty() {
                            raw_text = serde_json::to_string_pretty(&parsed).unwrap_or(json_str);
                        }
                    }
                }
            }
        }
    }

    if raw_text.is_empty() && nodes.is_empty() {
        return Err("ไม่สามารถรัน EXPLAIN ANALYZE สำหรับคำสั่งนี้ได้".into());
    }

    Ok(ExplainResponse {
        total_ms,
        nodes,
        raw_plan: raw_text,
        elapsed_ms: start.elapsed().as_millis(),
    })
}

// --- Inline Column Profile ---

pub fn compute_column_profile(
    conn_mutex: &Mutex<Connection>,
    sql: &str,
    column: &str,
) -> Result<ColumnProfileResponse, String> {
    let stmts = split_sql_statements(sql);
    let Some(last_sql) = stmts.last() else {
        return Err("ไม่พบคำสั่ง SQL".into());
    };
    let trimmed = last_sql.trim().trim_end_matches(';').trim();
    if !can_wrap_as_subquery(trimmed) {
        return Err("รองรับการคำนวณโปรไฟล์คอลัมน์เฉพาะคำสั่ง SELECT / WITH / FROM".into());
    }

    let start = Instant::now();
    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
    let esc_col = column.replace('"', "\"\"");

    let stats_sql = format!(
        "SELECT
            COUNT(*)::BIGINT AS total_rows,
            SUM(CASE WHEN \"{esc_col}\" IS NULL THEN 1 ELSE 0 END)::BIGINT AS null_count,
            COUNT(DISTINCT \"{esc_col}\")::BIGINT AS distinct_count,
            MIN(\"{esc_col}\")::VARCHAR AS min_val,
            MAX(\"{esc_col}\")::VARCHAR AS max_val,
            ROUND(AVG(TRY_CAST(\"{esc_col}\" AS DOUBLE)), 4)::VARCHAR AS avg_val,
            ROUND(MEDIAN(TRY_CAST(\"{esc_col}\" AS DOUBLE)), 4)::VARCHAR AS median_val
         FROM (\n{trimmed}\n) AS __duck_ui_prof__"
    );

    struct ColumnStatsRow {
        total_rows: i64,
        null_count: i64,
        distinct_count: i64,
        min_val: Option<String>,
        max_val: Option<String>,
        avg_val: Option<String>,
        median_val: Option<String>,
    }

    let stats = conn
        .query_row(&stats_sql, [], |row| {
            Ok(ColumnStatsRow {
                total_rows: row.get(0).unwrap_or(0),
                null_count: row.get(1).unwrap_or(0),
                distinct_count: row.get(2).unwrap_or(0),
                min_val: row.get(3).ok().flatten(),
                max_val: row.get(4).ok().flatten(),
                avg_val: row.get(5).ok().flatten(),
                median_val: row.get(6).ok().flatten(),
            })
        })
        .map_err(|e| format!("คำนวณสถิติคอลัมน์ \"{column}\" ไม่สำเร็จ: {e}"))?;

    let top_sql = format!(
        "SELECT COALESCE(\"{esc_col}\"::VARCHAR, 'NULL') AS v, COUNT(*)::BIGINT AS c
         FROM (\n{trimmed}\n) AS __duck_ui_prof__
         GROUP BY 1
         ORDER BY 2 DESC, 1 ASC
         LIMIT 8"
    );
    let mut top_values = Vec::new();
    if let Ok(mut stmt) = conn.prepare(&top_sql) {
        if let Ok(mut rows) = stmt.query([]) {
            while let Ok(Some(row)) = rows.next() {
                if let (Ok(v), Ok(c)) = (row.get::<_, String>(0), row.get::<_, i64>(1)) {
                    let pct = if stats.total_rows > 0 {
                        (c as f64) * 100.0 / (stats.total_rows as f64)
                    } else {
                        0.0
                    };
                    top_values.push(TopValueEntry {
                        value: v,
                        count: c,
                        pct,
                    });
                }
            }
        }
    }

    Ok(ColumnProfileResponse {
        column: column.to_string(),
        total_rows: stats.total_rows,
        null_count: stats.null_count,
        distinct_count: stats.distinct_count,
        min_val: stats.min_val,
        max_val: stats.max_val,
        avg_val: stats.avg_val,
        median_val: stats.median_val,
        top_values,
        elapsed_ms: start.elapsed().as_millis(),
    })
}

// --- Multi-Database ATTACH (DuckDB & SQLite) ---

pub fn file_looks_like_sqlite(path: &str) -> bool {
    let lower = path.to_lowercase();
    if lower.ends_with(".sqlite") || lower.ends_with(".sqlite3") {
        return true;
    }
    if let Ok(mut f) = File::open(path) {
        let mut magic = [0u8; 16];
        if f.read_exact(&mut magic).is_ok() {
            return &magic == b"SQLite format 3\0";
        }
    }
    false
}

fn ensure_sqlite_loaded(conn: &Connection) -> Result<(), String> {
    if conn.execute_batch("LOAD sqlite;").is_ok() {
        return Ok(());
    }
    conn.execute_batch("INSTALL sqlite; LOAD sqlite;")
        .map_err(|e| {
            format!(
                "โหลด SQLite Extension ไม่สำเร็จ (หากไม่มีอินเทอร์เน็ต ให้ติดตั้ง sqlite extension ล่วงหน้าก่อนใช้งาน Offline): {e}"
            )
        })
}

pub fn attach_database_file(
    conn: &Connection,
    path: &str,
    alias_opt: Option<&str>,
    read_only: bool,
) -> Result<(String, String), String> {
    let raw_alias = alias_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            Path::new(path)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("attached_db")
                .to_string()
        });
    let alias = sanitize_identifier(&raw_alias);
    let esc_alias = alias.replace('"', "\"\"");
    let esc_path = path.replace('\'', "''");

    let is_sqlite = file_looks_like_sqlite(path);
    let db_type = if is_sqlite { "sqlite" } else { "duckdb" };

    let sql = if is_sqlite {
        ensure_sqlite_loaded(conn)?;
        if read_only {
            format!("ATTACH '{esc_path}' AS \"{esc_alias}\" (TYPE SQLITE, READ_ONLY);")
        } else {
            format!("ATTACH '{esc_path}' AS \"{esc_alias}\" (TYPE SQLITE);")
        }
    } else if read_only {
        format!("ATTACH '{esc_path}' AS \"{esc_alias}\" (READ_ONLY);")
    } else {
        format!("ATTACH '{esc_path}' AS \"{esc_alias}\";")
    };

    conn.execute_batch(&sql)
        .map_err(|e| format!("ไม่สามารถ Attach ฐานข้อมูล \"{alias}\" ได้: {e}"))?;
    Ok((alias, db_type.to_string()))
}

pub fn detach_database(conn: &Connection, alias: &str) -> Result<(), String> {
    let trimmed = alias.trim();
    if trimmed.is_empty() {
        return Err("ไม่ได้ระบุชื่อฐานข้อมูลที่ต้องการ Detach".into());
    }
    let esc = trimmed.replace('"', "\"\"");
    conn.execute_batch(&format!("DETACH \"{esc}\";"))
        .map_err(|e| format!("Detach \"{trimmed}\" ไม่สำเร็จ: {e}"))
}

// --- CSV Import Wizard ---

pub fn build_csv_read_expr(req: &CsvWizardRequest) -> String {
    let esc_path = req.path.replace('\'', "''");
    let mut opts: Vec<String> = Vec::new();

    if let Some(d) = req
        .delim
        .as_deref()
        .filter(|s| !s.is_empty() && *s != "auto")
    {
        let escaped_d = match d {
            "\\t" | "\t" => "\\t".to_string(),
            other => other.replace('\'', "''"),
        };
        opts.push(format!("delim = '{escaped_d}'"));
    }
    if req.skip > 0 {
        opts.push(format!("skip = {}", req.skip));
    }
    if !req.header {
        opts.push("header = false".to_string());
    }
    if req.all_varchar {
        opts.push("all_varchar = true".to_string());
    }
    if req.ignore_errors {
        opts.push("ignore_errors = true".to_string());
    }
    if let Some(enc) = req
        .encoding
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("auto"))
    {
        let esc_enc = enc.replace('\'', "''");
        opts.push(format!("encoding = '{esc_enc}'"));
    }

    if opts.is_empty() {
        format!("read_csv('{esc_path}')")
    } else {
        format!("read_csv('{esc_path}', {})", opts.join(", "))
    }
}

pub fn preview_csv_wizard(
    conn_mutex: &Mutex<Connection>,
    req: &CsvWizardRequest,
) -> Result<CsvPreviewResponse, String> {
    let view_name = req
        .view_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(sanitize_identifier)
        .unwrap_or_else(|| crate::sql::sanitize_view_name(&req.path));
    let esc_view = view_name.replace('"', "\"\"");

    let read_expr = build_csv_read_expr(req);
    let generated_sql =
        format!("CREATE OR REPLACE VIEW \"{esc_view}\" AS\nSELECT *\nFROM {read_expr};");
    let preview_sql = format!("SELECT * FROM {read_expr} LIMIT 20");

    let resp = execute_duckdb(conn_mutex, &preview_sql, 20, None)?;
    Ok(CsvPreviewResponse {
        columns: resp.columns,
        column_types: resp.column_types,
        rows: resp.rows,
        generated_sql,
        view_name,
        note: None,
    })
}

// --- Table Diff (Schema Diff + Row Diff) ---

fn format_qualified_table(db: Option<&str>, table: &str) -> String {
    let esc_t = table.replace('"', "\"\"");
    match db.map(str::trim).filter(|s| !s.is_empty() && *s != "main") {
        Some(d) => format!("\"{}\".\"{esc_t}\"", d.replace('"', "\"\"")),
        None => format!("\"{esc_t}\""),
    }
}

fn describe_table_schema(conn: &Connection, qual: &str) -> Result<Vec<(String, String)>, String> {
    let mut stmt = conn
        .prepare(&format!("DESCRIBE {qual}"))
        .map_err(|e| format!("อ่านโครงสร้างตาราง {qual} ไม่สำเร็จ: {e}"))?;
    let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
    let mut cols = Vec::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let name: String = row.get(0).map_err(|e| e.to_string())?;
        let dtype: String = row.get(1).map_err(|e| e.to_string())?;
        cols.push((name, dtype));
    }
    Ok(cols)
}

fn fetch_diff_sample(
    conn: &Connection,
    sql: &str,
    col_count: usize,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let (exec_sql, _) = prepare_display_sql_and_types(conn, sql);
    let mut stmt = conn.prepare(&exec_sql).map_err(|e| e.to_string())?;
    let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let mut rec = Vec::with_capacity(col_count);
        for i in 0..col_count {
            let val = match row.get_ref(i) {
                Ok(ValueRef::Null) => None,
                Ok(other) => Some(format_value_ref(other)),
                Err(_) => row
                    .get::<_, String>(i)
                    .ok()
                    .or_else(|| Some(GEOMETRY_HINT.to_string())),
            };
            rec.push(val);
        }
        out.push(rec);
    }
    Ok(out)
}

pub fn compute_table_diff(
    conn_mutex: &Mutex<Connection>,
    req: &TableDiffRequest,
) -> Result<TableDiffResponse, String> {
    let start = Instant::now();
    let qual_a = format_qualified_table(req.db_a.as_deref(), req.table_a.trim());
    let qual_b = format_qualified_table(req.db_b.as_deref(), req.table_b.trim());

    let conn = conn_mutex
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let cols_a = describe_table_schema(&conn, &qual_a)?;
    let cols_b = describe_table_schema(&conn, &qual_b)?;

    let map_b: BTreeMap<String, (String, String)> = cols_b
        .iter()
        .map(|(n, t)| (n.to_lowercase(), (n.clone(), t.clone())))
        .collect();
    let mut seen_b = HashSet::new();

    let mut schema_diff = Vec::new();
    let mut common_pairs: Vec<(String, String)> = Vec::new();

    for (name_a, type_a) in &cols_a {
        let key = name_a.to_lowercase();
        if let Some((name_b, type_b)) = map_b.get(&key) {
            seen_b.insert(key);
            common_pairs.push((name_a.clone(), name_b.clone()));
            let status = if type_a.eq_ignore_ascii_case(type_b) {
                "same"
            } else {
                "type_changed"
            };
            schema_diff.push(SchemaDiffItem {
                column: name_a.clone(),
                status: status.to_string(),
                type_a: Some(type_a.clone()),
                type_b: Some(type_b.clone()),
            });
        } else {
            schema_diff.push(SchemaDiffItem {
                column: name_a.clone(),
                status: "only_in_a".to_string(),
                type_a: Some(type_a.clone()),
                type_b: None,
            });
        }
    }

    for (name_b, type_b) in &cols_b {
        if !seen_b.contains(&name_b.to_lowercase()) {
            schema_diff.push(SchemaDiffItem {
                column: name_b.clone(),
                status: "only_in_b".to_string(),
                type_a: None,
                type_b: Some(type_b.clone()),
            });
        }
    }

    let rows_a: i64 = conn
        .query_row(&format!("SELECT COUNT(*)::BIGINT FROM {qual_a}"), [], |r| {
            r.get(0)
        })
        .unwrap_or(0);
    let rows_b: i64 = conn
        .query_row(&format!("SELECT COUNT(*)::BIGINT FROM {qual_b}"), [], |r| {
            r.get(0)
        })
        .unwrap_or(0);

    let common_columns: Vec<String> = common_pairs.iter().map(|(a, _)| a.clone()).collect();
    if common_pairs.is_empty() {
        return Ok(TableDiffResponse {
            rows_a,
            rows_b,
            only_in_a_count: rows_a,
            only_in_b_count: rows_b,
            common_columns: vec![],
            schema_diff,
            sample_columns: vec![],
            only_in_a_sample: vec![],
            only_in_b_sample: vec![],
            diff_sql: format!("-- ไม่พบคอลัมน์ชื่อตรงกันระหว่าง {qual_a} และ {qual_b}"),
            elapsed_ms: start.elapsed().as_millis(),
        });
    }

    let proj_a = common_pairs
        .iter()
        .map(|(a, _)| {
            let e = a.replace('"', "\"\"");
            format!("CAST(\"{e}\" AS VARCHAR) AS \"{e}\"")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let proj_b = common_pairs
        .iter()
        .map(|(a, b)| {
            let ea = a.replace('"', "\"\"");
            let eb = b.replace('"', "\"\"");
            format!("CAST(\"{eb}\" AS VARCHAR) AS \"{ea}\"")
        })
        .collect::<Vec<_>>()
        .join(", ");

    let sql_a_minus_b =
        format!("(SELECT {proj_a} FROM {qual_a} EXCEPT SELECT {proj_b} FROM {qual_b})");
    let sql_b_minus_a =
        format!("(SELECT {proj_b} FROM {qual_b} EXCEPT SELECT {proj_a} FROM {qual_a})");

    let only_in_a_count: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*)::BIGINT FROM {sql_a_minus_b} AS __d1__"),
            [],
            |r| r.get(0),
        )
        .map_err(|e| format!("เทียบแถว A - B ไม่สำเร็จ: {e}"))?;
    let only_in_b_count: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*)::BIGINT FROM {sql_b_minus_a} AS __d2__"),
            [],
            |r| r.get(0),
        )
        .map_err(|e| format!("เทียบแถว B - A ไม่สำเร็จ: {e}"))?;

    let sample_limit = 200usize;
    let only_in_a_sample = fetch_diff_sample(
        &conn,
        &format!("SELECT * FROM {sql_a_minus_b} AS __d1__ LIMIT {sample_limit}"),
        common_columns.len(),
    )?;
    let only_in_b_sample = fetch_diff_sample(
        &conn,
        &format!("SELECT * FROM {sql_b_minus_a} AS __d2__ LIMIT {sample_limit}"),
        common_columns.len(),
    )?;

    let diff_sql = format!(
        "-- แถวที่มีเฉพาะใน {qual_a}\nSELECT 'ONLY_IN_A' AS _diff_side, * FROM {sql_a_minus_b} AS a_only\nUNION ALL\n-- แถวที่มีเฉพาะใน {qual_b}\nSELECT 'ONLY_IN_B' AS _diff_side, * FROM {sql_b_minus_a} AS b_only\nLIMIT 500;"
    );

    Ok(TableDiffResponse {
        rows_a,
        rows_b,
        only_in_a_count,
        only_in_b_count,
        sample_columns: common_columns.clone(),
        common_columns,
        schema_diff,
        only_in_a_sample,
        only_in_b_sample,
        diff_sql,
        elapsed_ms: start.elapsed().as_millis(),
    })
}

pub fn read_resource_status(conn: &Connection) -> ResourceStatusResponse {
    let (memory_used_bytes, temp_used_bytes): (i64, i64) = conn
        .query_row(
            "SELECT COALESCE(SUM(memory_usage_bytes), 0)::BIGINT, COALESCE(SUM(temporary_storage_bytes), 0)::BIGINT FROM duckdb_memory()",
            [],
            |row| Ok((row.get(0).unwrap_or(0), row.get(1).unwrap_or(0))),
        )
        .unwrap_or((0, 0));

    let memory_limit: String = conn
        .query_row(
            "SELECT current_setting('memory_limit')::VARCHAR",
            [],
            |row| row.get(0),
        )
        .unwrap_or_else(|_| "auto".to_string());

    let temp_directory: String = conn
        .query_row(
            "SELECT current_setting('temp_directory')::VARCHAR",
            [],
            |row| row.get(0),
        )
        .unwrap_or_default();

    let threads: String = conn
        .query_row("SELECT current_setting('threads')::VARCHAR", [], |row| {
            row.get(0)
        })
        .unwrap_or_else(|_| "auto".to_string());

    ResourceStatusResponse {
        busy: false,
        memory_used_bytes,
        temp_used_bytes,
        memory_limit,
        temp_directory,
        threads,
    }
}

pub fn paths_refer_to_same_file(a: &str, b: &str) -> bool {
    if let (Ok(ca), Ok(cb)) = (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        return ca == cb;
    }
    let norm_a = a.replace('\\', "/");
    let norm_b = b.replace('\\', "/");
    if cfg!(target_os = "windows") {
        norm_a.eq_ignore_ascii_case(&norm_b)
    } else {
        norm_a == norm_b
    }
}

pub fn atomic_copy_database_to_file(conn: &Connection, target_path: &str) -> Result<(), String> {
    let dst = Path::new(target_path);
    let tmp_path = format!("{target_path}.ducksave.{}", std::process::id());
    let tmp_wal = format!("{tmp_path}.wal");
    let _ = std::fs::remove_file(&tmp_path);
    let _ = std::fs::remove_file(&tmp_wal);

    let current_db: String = conn
        .query_row("SELECT current_database()", [], |row| row.get(0))
        .unwrap_or_else(|_| "memory".to_string());
    let escaped_curr = current_db.replace('"', "\"\"");
    let escaped_tmp = tmp_path.replace('\'', "''");

    let copy_res = conn.execute_batch(&format!(
        "ATTACH '{escaped_tmp}' AS __save_target__;
         COPY FROM DATABASE \"{escaped_curr}\" TO __save_target__;
         CHECKPOINT __save_target__;
         DETACH __save_target__;"
    ));
    if let Err(e) = copy_res {
        let _ = conn.execute_batch("DETACH IF EXISTS __save_target__;");
        let _ = std::fs::remove_file(&tmp_path);
        let _ = std::fs::remove_file(&tmp_wal);
        return Err(e.to_string());
    }

    let _ = std::fs::remove_file(&tmp_wal);

    let backup_path = PathBuf::from(format!("{target_path}.duckbak.{}", std::process::id()));
    let dst_wal = format!("{target_path}.wal");
    let had_existing = dst.exists();

    if had_existing {
        let _ = std::fs::remove_file(&backup_path);
        std::fs::rename(dst, &backup_path)
            .map_err(|e| format!("ไม่สามารถย้ายไฟล์เดิมเพื่อบันทึกทับได้: {e}"))?;
    }

    if let Err(e) = std::fs::rename(&tmp_path, dst) {
        if had_existing {
            let _ = std::fs::rename(&backup_path, dst);
        }
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("ไม่สามารถบันทึกไฟล์ปลายทางได้: {e}"));
    }

    if had_existing {
        let _ = std::fs::remove_file(&backup_path);
    }
    let _ = std::fs::remove_file(&dst_wal);
    Ok(())
}

pub fn prepend_utf8_bom_streaming(src_path: &str, dst_path: &str) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_statement_logs_and_explain_and_diff_work() {
        let conn = Connection::open_in_memory().unwrap();
        let conn_mutex = Mutex::new(conn);

        let resp = execute_duckdb(
            &conn_mutex,
            "CREATE TABLE t_a (id INT, name VARCHAR);
             INSERT INTO t_a VALUES (1, 'one'), (2, 'two');
             CREATE TABLE t_b (id INT, name VARCHAR, extra INT);
             INSERT INTO t_b VALUES (1, 'one', 10), (3, 'three', 30);
             SELECT * FROM t_a ORDER BY id;",
            100,
            None,
        )
        .unwrap();

        assert_eq!(resp.statements_executed, 5);
        assert_eq!(resp.step_logs.len(), 5);
        assert_eq!(resp.row_count, 2);

        let exp = explain_query(&conn_mutex, "SELECT COUNT(*) FROM t_a").unwrap();
        assert!(!exp.raw_plan.is_empty());

        let diff = compute_table_diff(
            &conn_mutex,
            &TableDiffRequest {
                table_a: "t_a".into(),
                table_b: "t_b".into(),
                db_a: None,
                db_b: None,
            },
        )
        .unwrap();
        assert_eq!(diff.rows_a, 2);
        assert_eq!(diff.rows_b, 2);
        assert_eq!(diff.only_in_a_count, 1);
        assert_eq!(diff.only_in_b_count, 1);
        assert_eq!(diff.common_columns, vec!["id", "name"]);

        let prof = compute_column_profile(&conn_mutex, "SELECT * FROM t_a", "id").unwrap();
        assert_eq!(prof.total_rows, 2);
        assert_eq!(prof.null_count, 0);
        assert_eq!(prof.distinct_count, 2);
    }

    #[test]
    fn csv_wizard_expression_builds_cleanly() {
        let req = CsvWizardRequest {
            path: "C:/data/farm.csv".into(),
            delim: Some("\\t".into()),
            skip: 2,
            header: true,
            all_varchar: true,
            ignore_errors: true,
            encoding: None,
            view_name: None,
        };
        let expr = build_csv_read_expr(&req);
        assert!(expr.contains("delim = '\\t'"));
        assert!(expr.contains("skip = 2"));
        assert!(expr.contains("all_varchar = true"));
        assert!(expr.contains("ignore_errors = true"));
    }
}
