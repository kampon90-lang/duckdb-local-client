use duckdb::{Connection, types::ValueRef};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::Instant,
};

use crate::{
    format::{GEOMETRY_HINT, format_value_ref, prepare_display_sql_and_types, value_ref_sql_type},
    spatial::{get_spatial_status, try_load_spatial_offline},
    sql::{can_wrap_as_subquery, split_sql_statements},
    state::{AppState, ResourceConfig, current_db_info},
    types::{
        CountRowsResponse, QueryResponse, ResourceStatusResponse, SchemaColumn, SchemaObject,
        SchemaResponse,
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
        .conn
        .lock()
        .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

    let (db_label, db_path) = current_db_info(&state.db_path);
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
        using_fallback_port: state.using_fallback_port,
        port: state.bound_port,
        shutdown_grace_secs: state.shutdown_grace_secs,
        objects,
    })
}

pub fn execute_duckdb(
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
    let (exec_sql, described_types) = prepare_display_sql_and_types(&conn, last_sql);
    let mut stmt = conn.prepare(&exec_sql).map_err(|e| {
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

    let mut column_types: Vec<String> = if described_types.len() == col_count {
        described_types
    } else {
        vec![String::new(); col_count]
    };

    let mut rows = Vec::with_capacity(max_rows.min(1024));
    let mut truncated = false;

    // หยุดอ่านทันทีเมื่อพบว่ามีแถวเกิน max_rows เพื่อไม่เสียเวลาสแกนไฟล์ขนาดใหญ่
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

/// Saves the active database to `target_path` safely via a temporary file in the same directory.
/// Existing files are only replaced after `COPY FROM DATABASE` succeeds completely.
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

    // Replace destination atomically where possible; on Windows move old file to backup first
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
