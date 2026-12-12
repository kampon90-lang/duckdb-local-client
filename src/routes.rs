use axum::{
    Json,
    body::Bytes,
    extract::{
        State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::IntoResponse,
};
use duckdb::Connection;
use std::{
    path::{Path, PathBuf},
    time::Instant,
};

use crate::{
    db::{
        apply_resource_config, atomic_copy_database_to_file, count_query_rows, execute_duckdb,
        fetch_schema, init_connection, paths_refer_to_same_file, prepend_utf8_bom_streaming,
        read_resource_status,
    },
    dialogs::{
        pick_csv_files_native, pick_data_files_native, pick_db_file_native,
        pick_excel_files_native, pick_folder_native, pick_gis_files_native,
        pick_save_db_path_native, pick_save_path_native, pick_save_sql_path_native,
        pick_sql_file_native,
    },
    error::{AppError, AppResult, run_blocking, run_blocking_json},
    excel::{export_to_xlsx, import_excel_workbook, is_excel_path},
    spatial::{create_gis_view, ensure_spatial_loaded, get_spatial_status, is_gis_path},
    sql::{
        build_preview_sql_for_object, is_ddl_statement, sanitize_view_name, split_sql_statements,
        wrap_for_copy,
    },
    state::{AppState, ClientGuard, ResourceConfig, current_db_info},
    types::{
        CountRowsRequest, CountRowsResponse, CreateViewsResponse, CustomSnippet, DbActionResponse,
        DropObjectRequest, DropResponse, ExportRequest, ExportResponse, GisImportRequest,
        MaterializeRequest, MaterializeResponse, OpenSqlResponse, PickDirResponse,
        PickFilesResponse, QueryRequest, QueryResponse, ResourceConfigRequest,
        ResourceStatusResponse, SaveSnippetsRequest, SaveSnippetsResponse, SaveSqlRequest,
        SaveSqlResponse, SchemaResponse, SnippetsResponse, SpatialLoadResponse, ValidateRequest,
        ValidateResponse, ViewSqlRequest, ViewSqlResponse,
    },
};

// --- Schema, Spatial, Query, Validation, Export ---

pub async fn get_schema(State(state): State<AppState>) -> AppResult<SchemaResponse> {
    run_blocking_json(move || fetch_schema(&state)).await
}

pub async fn load_spatial_endpoint(
    State(state): State<AppState>,
) -> AppResult<SpatialLoadResponse> {
    let conn = state.conn.clone();
    run_blocking_json(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let message = ensure_spatial_loaded(&conn)?;
        let (loaded, install_path) = get_spatial_status(&conn);
        Ok(SpatialLoadResponse {
            loaded,
            message,
            install_path,
        })
    })
    .await
}

pub async fn validate_sql(
    State(state): State<AppState>,
    Json(req): Json<ValidateRequest>,
) -> Json<ValidateResponse> {
    let stmts = split_sql_statements(&req.sql);
    if stmts.is_empty() {
        return Json(ValidateResponse {
            status: "empty",
            message: "พร้อมตรวจสอบ SQL".into(),
        });
    }

    let conn_arc = state.conn.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = match conn_arc.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                return ValidateResponse {
                    status: "busy",
                    message: "กำลังรันคำสั่งอื่นอยู่".into(),
                };
            }
        };

        let total = stmts.len();
        let mut saw_ddl = false;
        for (idx, stmt_sql) in stmts.iter().enumerate() {
            if let Err(e) = conn.prepare(stmt_sql) {
                let err_str = e.to_string();
                // หากมีคำสั่ง DDL (เช่น CREATE TABLE/VIEW) อยู่ก่อนหน้า คำสั่งถัดไปอาจอ้างถึงชื่อที่ยังไม่ถูกสร้างจริง
                if saw_ddl && err_str.contains("Catalog Error") {
                    return ValidateResponse {
                        status: "ok",
                        message: format!(
                            "SQL ถูกต้อง ({total} คำสั่ง • คำสั่งถัดไปอ้างอิงวัตถุที่สร้างในสคริปต์นี้)"
                        ),
                    };
                }
                let msg = if total > 1 {
                    format!("คำสั่งที่ {}: {err_str}", idx + 1)
                } else {
                    err_str
                };
                return ValidateResponse {
                    status: "error",
                    message: msg,
                };
            }
            if is_ddl_statement(stmt_sql) {
                saw_ddl = true;
            }
        }

        ValidateResponse {
            status: "ok",
            message: if total > 1 {
                format!("SQL ถูกต้อง ({total} คำสั่ง) พร้อมรัน")
            } else {
                "SQL ถูกต้อง พร้อมรัน".into()
            },
        }
    })
    .await
    .unwrap_or_else(|e| ValidateResponse {
        status: "error",
        message: format!("Validation worker error: {e}"),
    });

    Json(res)
}

pub async fn run_query(
    State(state): State<AppState>,
    Json(req): Json<QueryRequest>,
) -> AppResult<QueryResponse> {
    let sql = req.sql.trim().to_string();
    if sql.is_empty() {
        return Err(AppError::bad_request("กรุณาพิมพ์คำสั่ง SQL"));
    }

    let max_rows = req.max_rows.clamp(1, 50_000);
    let conn = state.conn.clone();
    run_blocking_json(move || execute_duckdb(&conn, &sql, max_rows)).await
}

pub async fn count_rows(
    State(state): State<AppState>,
    Json(req): Json<CountRowsRequest>,
) -> AppResult<CountRowsResponse> {
    let sql = req.sql.trim().to_string();
    if sql.is_empty() {
        return Err(AppError::bad_request("กรุณาพิมพ์คำสั่ง SQL"));
    }
    let conn = state.conn.clone();
    run_blocking_json(move || count_query_rows(&conn, &sql)).await
}

pub async fn cancel_query(State(state): State<AppState>) -> StatusCode {
    state.trigger_interrupt();
    StatusCode::OK
}

pub async fn export_query(
    State(state): State<AppState>,
    Json(req): Json<ExportRequest>,
) -> AppResult<ExportResponse> {
    let stmts = split_sql_statements(&req.sql);
    if stmts.is_empty() {
        return Err(AppError::bad_request("ไม่มีคำสั่ง SQL สำหรับ Export"));
    }

    // ตรวจสอบล่วงหน้าว่าคำสั่งสุดท้ายรองรับ COPY หรือไม่ ก่อนเปิด Save Dialog
    let wrapped_preview = wrap_for_copy(stmts.last().unwrap()).map_err(AppError::bad_request)?;

    let save_path = tokio::task::spawn_blocking(pick_save_path_native)
        .await
        .ok()
        .flatten();

    let Some(path) = save_path else {
        return Ok(Json(ExportResponse {
            cancelled: true,
            path: None,
            format_label: String::new(),
            elapsed_ms: 0,
        }));
    };

    let conn = state.conn.clone();
    let csv_bom = req.csv_bom;
    let path_for_exec = path.clone();

    let (format_label, elapsed_ms) = run_blocking(move || {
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

        let format_label = if lower.ends_with(".xlsx") {
            let written_rows = export_to_xlsx(&conn, target_sql, &path_for_exec)?;
            format!("Excel (.xlsx • {written_rows} rows)")
        } else if lower.ends_with(".parquet") {
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' (FORMAT PARQUET, COMPRESSION ZSTD);"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "Parquet (ZSTD)".to_string()
        } else if lower.ends_with(".geojson") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'GeoJSON');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "GeoJSON".to_string()
        } else if lower.ends_with(".kml") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'KML');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "KML (Google My Maps)".to_string()
        } else if lower.ends_with(".gpkg") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'GPKG');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "GeoPackage".to_string()
        } else if lower.ends_with(".shp") {
            ensure_spatial_loaded(&conn)?;
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "ESRI Shapefile".to_string()
        } else if csv_bom {
            let tmp_path = format!("{path_for_exec}.ducktmp.{}", std::process::id());
            let escaped_tmp = tmp_path.replace('\'', "''");
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_tmp}' (FORMAT CSV, HEADER, DELIMITER ',');"
            );
            if let Err(e) = conn.execute_batch(&copy_sql) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(e.to_string());
            }
            prepend_utf8_bom_streaming(&tmp_path, &path_for_exec)?;
            "CSV [UTF-8 BOM]".to_string()
        } else {
            let copy_sql = format!(
                "COPY {wrapped_preview} TO '{escaped_path}' (FORMAT CSV, HEADER, DELIMITER ',');"
            );
            conn.execute_batch(&copy_sql).map_err(|e| e.to_string())?;
            "CSV".to_string()
        };

        Ok((format_label, start.elapsed().as_millis()))
    })
    .await?;

    Ok(Json(ExportResponse {
        cancelled: false,
        path: Some(path),
        format_label,
        elapsed_ms,
    }))
}

// --- File Pickers & Data Import ---

pub async fn pick_files() -> Json<PickFilesResponse> {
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

pub async fn create_views_from_files(
    State(state): State<AppState>,
    body: Bytes,
) -> AppResult<CreateViewsResponse> {
    let req: GisImportRequest = serde_json::from_slice(&body).unwrap_or_default();
    let paths = tokio::task::spawn_blocking(pick_data_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return Ok(Json(CreateViewsResponse {
            created: vec![],
            suggested_sql: None,
            detail: None,
        }));
    }

    let conn = state.conn.clone();
    let encoding_pref = req.encoding;
    run_blocking_json(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let mut created = Vec::new();
        let mut excel_rows_total = 0usize;
        let mut excel_warnings = Vec::new();
        let mut gis_count = 0usize;
        let mut used_encodings: Vec<String> = Vec::new();

        for p in paths {
            if is_excel_path(&p) {
                let res = import_excel_workbook(&conn, &p)?;
                created.extend(res.tables);
                excel_rows_total += res.total_rows;
                excel_warnings.extend(res.warnings);
            } else if is_gis_path(&p) {
                ensure_spatial_loaded(&conn)?;
                let (view_name, enc) = create_gis_view(&conn, &p, encoding_pref.as_deref())?;
                created.push(view_name);
                gis_count += 1;
                if let Some(e) = enc {
                    if !used_encodings.contains(&e) {
                        used_encodings.push(e);
                    }
                }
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

        let mut notes = Vec::new();
        if gis_count > 0 {
            let enc_note = if used_encodings.is_empty() {
                String::new()
            } else {
                format!(" • ENCODING={}", used_encodings.join(", "))
            };
            notes.push(format!(
                "โหลดไฟล์ GIS ({gis_count} เลเยอร์{enc_note}) ผ่าน ST_Read"
            ));
        }
        if excel_rows_total > 0 {
            notes.push(format!("นำเข้าข้อมูล Excel รวม {excel_rows_total} แถว"));
        }
        if !excel_warnings.is_empty() {
            notes.push(format!("คำเตือน: {}", excel_warnings.join("; ")));
        }

        let detail = if notes.is_empty() {
            None
        } else {
            Some(notes.join(" | "))
        };

        Ok(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await
}

pub async fn import_gis_files(
    State(state): State<AppState>,
    body: Bytes,
) -> AppResult<CreateViewsResponse> {
    let req: GisImportRequest = serde_json::from_slice(&body).unwrap_or_default();
    let paths = tokio::task::spawn_blocking(pick_gis_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return Ok(Json(CreateViewsResponse {
            created: vec![],
            suggested_sql: None,
            detail: None,
        }));
    }

    let conn = state.conn.clone();
    let encoding_pref = req.encoding;
    run_blocking_json(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        ensure_spatial_loaded(&conn)?;

        let mut created = Vec::new();
        let mut used_encodings: Vec<String> = Vec::new();
        for p in paths {
            let (view_name, enc) = create_gis_view(&conn, &p, encoding_pref.as_deref())?;
            created.push(view_name);
            if let Some(e) = enc {
                if !used_encodings.contains(&e) {
                    used_encodings.push(e);
                }
            }
        }

        let suggested_sql = created
            .first()
            .map(|v| build_preview_sql_for_object(&conn, v));
        let enc_note = if used_encodings.is_empty() {
            String::new()
        } else {
            format!(" • ENCODING={}", used_encodings.join(", "))
        };
        let detail = Some(format!(
            "โหลดไฟล์ GIS สำเร็จ ({} เลเยอร์{enc_note})",
            created.len()
        ));

        Ok(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await
}

pub async fn import_excel_files(State(state): State<AppState>) -> AppResult<CreateViewsResponse> {
    let paths = tokio::task::spawn_blocking(pick_excel_files_native)
        .await
        .unwrap_or_default();

    if paths.is_empty() {
        return Ok(Json(CreateViewsResponse {
            created: vec![],
            suggested_sql: None,
            detail: None,
        }));
    }

    let conn = state.conn.clone();
    run_blocking_json(move || {
        let start = Instant::now();
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let mut created = Vec::new();
        let mut total_rows = 0usize;
        let mut all_warnings = Vec::new();

        for p in paths {
            let res = import_excel_workbook(&conn, &p)?;
            created.extend(res.tables);
            total_rows += res.total_rows;
            all_warnings.extend(res.warnings);
        }

        if created.is_empty() {
            return Err("ไม่พบชีตที่มีข้อมูลในไฟล์ Excel ที่เลือก".to_string());
        }

        let suggested_sql = created
            .first()
            .map(|t| format!("SELECT *\nFROM \"{}\"\nLIMIT 100;", t.replace('"', "\"\"")));
        let warn_suffix = if all_warnings.is_empty() {
            String::new()
        } else {
            format!(" • คำเตือน: {}", all_warnings.join("; "))
        };
        let detail = Some(format!(
            "นำเข้า Excel {} ตาราง ({} แถว) ใน {} ms{warn_suffix}",
            created.len(),
            total_rows,
            start.elapsed().as_millis()
        ));

        Ok(CreateViewsResponse {
            created,
            suggested_sql,
            detail,
        })
    })
    .await
}

pub async fn create_view_from_folder(
    State(state): State<AppState>,
) -> AppResult<CreateViewsResponse> {
    let folder = tokio::task::spawn_blocking(pick_folder_native)
        .await
        .ok()
        .flatten();

    let Some(folder_path) = folder else {
        return Ok(Json(CreateViewsResponse {
            created: vec![],
            suggested_sql: None,
            detail: None,
        }));
    };

    let conn = state.conn.clone();
    run_blocking_json(move || {
        let mut csv_files = Vec::new();
        let mut parquet_files = Vec::new();
        let mut tsv_files = Vec::new();
        let mut json_files = Vec::new();

        let entries = std::fs::read_dir(&folder_path)
            .map_err(|e| format!("ไม่สามารถเปิดโฟลเดอร์ได้: {e}"))?;
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_file() {
                if let Some(ext) = p.extension().and_then(|s| s.to_str()) {
                    let norm = p.to_string_lossy().replace('\\', "/");
                    match ext.to_lowercase().as_str() {
                        "csv" => csv_files.push(norm),
                        "parquet" => parquet_files.push(norm),
                        "tsv" => tsv_files.push(norm),
                        "json" | "ndjson" => json_files.push(norm),
                        _ => {}
                    }
                }
            }
        }

        csv_files.sort();
        parquet_files.sort();
        tsv_files.sort();
        json_files.sort();

        // เลือกกลุ่มไฟล์ที่มีจำนวนมากที่สุด และส่งรายชื่อไฟล์ตรงเป็น Array เพื่อไม่ให้พังเมื่อชื่อโฟลเดอร์มีอักขระ glob ([ ] * ?)
        let groups: [(&str, &Vec<String>); 4] = [
            ("csv", &csv_files),
            ("parquet", &parquet_files),
            ("tsv", &tsv_files),
            ("json", &json_files),
        ];
        let (kind, chosen_files) = groups
            .iter()
            .filter(|(_, list)| !list.is_empty())
            .max_by_key(|(_, list)| list.len())
            .copied()
            .ok_or_else(|| {
                "ไม่พบไฟล์ .csv, .parquet, .tsv, .json หรือ .ndjson ในโฟลเดอร์ที่เลือก".to_string()
            })?;

        let other_types: Vec<String> = groups
            .iter()
            .filter(|(k, list)| *k != kind && !list.is_empty())
            .map(|(k, list)| format!(".{k} ({})", list.len()))
            .collect();
        let mixed_note = if other_types.is_empty() {
            String::new()
        } else {
            format!(" • ข้ามชนิดอื่น: {}", other_types.join(", "))
        };

        let file_list_sql = chosen_files
            .iter()
            .map(|p| format!("'{}'", p.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");

        let build_read_expr = |fname_opt: Option<&str>| -> (String, String) {
            let fname_clause = match fname_opt {
                Some(col) => format!(", filename = '{col}'"),
                None => String::new(),
            };
            let count = chosen_files.len();
            match kind {
                "csv" => (
                    format!("read_csv([{file_list_sql}], union_by_name = true{fname_clause})"),
                    format!("รวมไฟล์ .csv จำนวน {count} ไฟล์{mixed_note}"),
                ),
                "parquet" => (
                    format!("read_parquet([{file_list_sql}], union_by_name = true{fname_clause})"),
                    format!("รวมไฟล์ .parquet จำนวน {count} ไฟล์{mixed_note}"),
                ),
                "tsv" => (
                    format!(
                        "read_csv([{file_list_sql}], delim = '\t', union_by_name = true{fname_clause})"
                    ),
                    format!("รวมไฟล์ .tsv จำนวน {count} ไฟล์{mixed_note}"),
                ),
                _ => (
                    format!("read_json_auto([{file_list_sql}], union_by_name = true{fname_clause})"),
                    format!("รวมไฟล์ .json/.ndjson จำนวน {count} ไฟล์{mixed_note}"),
                ),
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
            let (read_expr, d) = build_read_expr(opt);
            let sql =
                format!("CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM {read_expr};");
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

        let suggested_sql = Some(format!("SELECT *\nFROM \"{escaped_view}\"\nLIMIT 100;"));
        Ok(CreateViewsResponse {
            created: vec![view_name],
            suggested_sql,
            detail: Some(detail),
        })
    })
    .await
}

// --- Object Management (Drop / Clear / View SQL / Materialize) ---

pub async fn drop_object(
    State(state): State<AppState>,
    Json(req): Json<DropObjectRequest>,
) -> AppResult<DropResponse> {
    let kind_sql = match req.kind.to_uppercase().as_str() {
        "TABLE" => "TABLE",
        "VIEW" => "VIEW",
        _ => {
            return Err(AppError::bad_request(
                "ชนิดของ Object ไม่ถูกต้อง (รองรับเฉพาะ TABLE หรือ VIEW)",
            ));
        }
    };

    let name = req.name.trim().to_string();
    if name.is_empty() {
        return Err(AppError::bad_request("ไม่ได้ระบุชื่อ Table หรือ View"));
    }

    let conn = state.conn.clone();
    run_blocking_json(move || {
        let conn = conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let escaped = name.replace('"', "\"\"");
        let sql = format!("DROP {kind_sql} IF EXISTS \"{escaped}\" CASCADE;");
        conn.execute_batch(&sql).map_err(|e| e.to_string())?;
        Ok(DropResponse { dropped: 1 })
    })
    .await
}

pub async fn clear_all_objects(State(state): State<AppState>) -> AppResult<DropResponse> {
    let conn = state.conn.clone();
    run_blocking_json(move || {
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

        Ok(DropResponse {
            dropped: views.len() + tables.len(),
        })
    })
    .await
}

pub async fn get_view_sql(
    State(state): State<AppState>,
    Json(req): Json<ViewSqlRequest>,
) -> AppResult<ViewSqlResponse> {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return Err(AppError::bad_request("ไม่ได้ระบุชื่อ View"));
    }

    let conn_arc = state.conn.clone();
    run_blocking_json(move || {
        let conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let raw_sql: String = conn
            .query_row(
                "SELECT sql FROM duckdb_views() WHERE schema_name = 'main' AND NOT internal AND view_name = ? LIMIT 1",
                [name.as_str()],
                |row| row.get(0),
            )
            .map_err(|e| format!("ไม่พบนิยาม SQL ของ View \"{name}\": {e}"))?;

        let trimmed = raw_sql.trim();
        let normalized =
            if trimmed.len() >= 12 && trimmed[..12].eq_ignore_ascii_case("CREATE VIEW ") {
                format!("CREATE OR REPLACE VIEW {}", &trimmed[12..])
            } else {
                trimmed.to_string()
            };
        let final_sql = if normalized.ends_with(';') {
            normalized
        } else {
            format!("{normalized};")
        };

        Ok(ViewSqlResponse {
            name,
            sql: final_sql,
        })
    })
    .await
}

pub async fn materialize_view(
    State(state): State<AppState>,
    Json(req): Json<MaterializeRequest>,
) -> AppResult<MaterializeResponse> {
    let source = req.name.trim().to_string();
    if source.is_empty() {
        return Err(AppError::bad_request("ไม่ได้ระบุชื่อ View ต้นทาง"));
    }

    let target = req
        .target_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&source)
        .to_string();
    let drop_view = req
        .drop_view
        .unwrap_or(target.eq_ignore_ascii_case(&source));

    let conn_arc = state.conn.clone();
    run_blocking_json(move || {
        let start = Instant::now();
        let conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let esc_src = source.replace('"', "\"\"");
        let esc_tgt = target.replace('"', "\"\"");

        if target.eq_ignore_ascii_case(&source) {
            let tmp_name = format!("__duck_mat_tmp_{}__", std::process::id());
            let esc_tmp = tmp_name.replace('"', "\"\"");
            let create_tmp =
                format!("CREATE OR REPLACE TABLE \"{esc_tmp}\" AS SELECT * FROM \"{esc_src}\";");
            conn.execute_batch(&create_tmp)
                .map_err(|e| format!("สร้างตารางชั่วคราวไม่สำเร็จ: {e}"))?;

            let swap_sql = format!(
                "DROP VIEW IF EXISTS \"{esc_src}\";
                 ALTER TABLE \"{esc_tmp}\" RENAME TO \"{esc_tgt}\";"
            );
            if let Err(e) = conn.execute_batch(&swap_sql) {
                let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS \"{esc_tmp}\";"));
                return Err(format!("สลับ VIEW เป็น TABLE ไม่สำเร็จ: {e}"));
            }
        } else {
            let create_sql =
                format!("CREATE OR REPLACE TABLE \"{esc_tgt}\" AS SELECT * FROM \"{esc_src}\";");
            conn.execute_batch(&create_sql)
                .map_err(|e| format!("สร้างตาราง \"{target}\" ไม่สำเร็จ: {e}"))?;

            if drop_view {
                let _ = conn.execute_batch(&format!("DROP VIEW IF EXISTS \"{esc_src}\";"));
            }
        }

        let row_count: i64 = conn
            .query_row(&format!("SELECT COUNT(*) FROM \"{esc_tgt}\""), [], |row| {
                row.get(0)
            })
            .unwrap_or(0);

        Ok(MaterializeResponse {
            table_name: target,
            row_count,
            elapsed_ms: start.elapsed().as_millis(),
        })
    })
    .await
}

// --- Database File Lifecycle (Open / Atomic Save / Reset Memory) ---

pub async fn open_db_file(State(state): State<AppState>) -> AppResult<DbActionResponse> {
    let picked = tokio::task::spawn_blocking(pick_db_file_native)
        .await
        .ok()
        .flatten();

    let Some(path) = picked else {
        let (db_label, db_path) = state.current_db_info();
        return Ok(Json(DbActionResponse {
            cancelled: true,
            db_label,
            db_path,
            message: "ยกเลิกการเปิดไฟล์ฐานข้อมูล".into(),
        }));
    };

    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();
    let resource_cfg_arc = state.resource_cfg.clone();

    run_blocking_json(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let (_, existing_path) = current_db_info(&db_path_arc);
        if existing_path
            .as_deref()
            .is_some_and(|existing| paths_refer_to_same_file(existing, &path))
        {
            let (db_label, db_path) = current_db_info(&db_path_arc);
            return Ok(DbActionResponse {
                cancelled: false,
                db_label,
                db_path,
                message: "ไฟล์ฐานข้อมูลนี้ถูกเปิดใช้งานอยู่แล้ว".into(),
            });
        }

        let new_conn = Connection::open(&path).map_err(|e| e.to_string())?;
        init_connection(&new_conn, &resource_cfg_arc);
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
    .await
}

pub async fn save_db_file(State(state): State<AppState>) -> AppResult<DbActionResponse> {
    let picked = tokio::task::spawn_blocking(pick_save_db_path_native)
        .await
        .ok()
        .flatten();

    let Some(mut path) = picked else {
        let (db_label, db_path) = state.current_db_info();
        return Ok(Json(DbActionResponse {
            cancelled: true,
            db_label,
            db_path,
            message: "ยกเลิกการบันทึกฐานข้อมูล".into(),
        }));
    };

    if !path.to_lowercase().ends_with(".duckdb") && !path.to_lowercase().ends_with(".db") {
        path.push_str(".duckdb");
    }

    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();
    let resource_cfg_arc = state.resource_cfg.clone();

    run_blocking_json(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;

        let (_, existing_path) = current_db_info(&db_path_arc);
        if existing_path
            .as_deref()
            .is_some_and(|existing| paths_refer_to_same_file(existing, &path))
        {
            conn.execute_batch("CHECKPOINT;")
                .map_err(|e| e.to_string())?;
            let (db_label, db_path) = current_db_info(&db_path_arc);
            return Ok(DbActionResponse {
                cancelled: false,
                db_label,
                db_path,
                message: format!("บันทึก Checkpoint ลงไฟล์เดิมเรียบร้อย: {path}"),
            });
        }

        // เขียนลงไฟล์ชั่วคราวก่อนแล้วค่อยสลับทับ เพื่อไม่ให้ไฟล์เดิมเสียหายหากเกิดข้อผิดพลาดกลางทาง
        atomic_copy_database_to_file(&conn, &path)?;

        let new_conn = Connection::open(&path).map_err(|e| e.to_string())?;
        init_connection(&new_conn, &resource_cfg_arc);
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
    .await
}

pub async fn reset_memory_db(State(state): State<AppState>) -> AppResult<DbActionResponse> {
    let conn_arc = state.conn.clone();
    let interrupt_arc = state.interrupt.clone();
    let db_path_arc = state.db_path.clone();
    let resource_cfg_arc = state.resource_cfg.clone();

    run_blocking_json(move || {
        let mut conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let new_conn = Connection::open_in_memory().map_err(|e| e.to_string())?;
        init_connection(&new_conn, &resource_cfg_arc);
        let new_interrupt = new_conn.interrupt_handle();
        *conn = new_conn;

        if let Ok(mut ig) = interrupt_arc.lock() {
            *ig = new_interrupt;
        }
        if let Ok(mut dp) = db_path_arc.lock() {
            *dp = None;
        }

        Ok(DbActionResponse {
            cancelled: false,
            db_label: ":memory:".into(),
            db_path: None,
            message: "สลับกลับไปใช้ฐานข้อมูล :memory: ใหม่เรียบร้อย".into(),
        })
    })
    .await
}

// --- SQL Files & Custom Snippets ---

pub async fn open_sql_file() -> AppResult<OpenSqlResponse> {
    let picked = tokio::task::spawn_blocking(pick_sql_file_native)
        .await
        .ok()
        .flatten();

    let Some(path) = picked else {
        return Ok(Json(OpenSqlResponse {
            cancelled: true,
            path: None,
            filename: None,
            content: None,
        }));
    };

    let path_clone = path.clone();
    let (filename, content) = run_blocking(move || {
        let raw =
            std::fs::read_to_string(&path_clone).map_err(|e| format!("อ่านไฟล์ SQL ไม่สำเร็จ: {e}"))?;
        let clean = raw.strip_prefix('\u{FEFF}').unwrap_or(&raw).to_string();
        let filename = Path::new(&path_clone)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("query.sql")
            .to_string();
        Ok((filename, clean))
    })
    .await?;

    Ok(Json(OpenSqlResponse {
        cancelled: false,
        path: Some(path),
        filename: Some(filename),
        content: Some(content),
    }))
}

pub async fn save_sql_file(Json(req): Json<SaveSqlRequest>) -> AppResult<SaveSqlResponse> {
    let default_name = req
        .suggested_name
        .as_deref()
        .map(str::trim)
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
        return Ok(Json(SaveSqlResponse {
            cancelled: true,
            path: None,
            filename: None,
        }));
    };

    if !path.to_lowercase().ends_with(".sql") && !path.to_lowercase().ends_with(".txt") {
        path.push_str(".sql");
    }

    let path_clone = path.clone();
    let content = req.content;
    let filename = run_blocking(move || {
        std::fs::write(&path_clone, content.as_bytes())
            .map_err(|e| format!("บันทึกไฟล์ SQL ไม่สำเร็จ: {e}"))?;
        let filename = Path::new(&path_clone)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("query.sql")
            .to_string();
        Ok(filename)
    })
    .await?;

    Ok(Json(SaveSqlResponse {
        cancelled: false,
        path: Some(path),
        filename: Some(filename),
    }))
}

fn snippets_file_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("snippets.json")))
        .unwrap_or_else(|| PathBuf::from("snippets.json"))
}

pub async fn get_snippets() -> AppResult<SnippetsResponse> {
    run_blocking_json(|| {
        let path = snippets_file_path();
        let path_str = path.to_string_lossy().replace('\\', "/");
        if !path.is_file() {
            return Ok(SnippetsResponse {
                exists: false,
                path: path_str,
                snippets: vec![],
            });
        }
        let raw = std::fs::read_to_string(&path)
            .map_err(|e| format!("อ่านไฟล์ snippets.json ไม่สำเร็จ: {e}"))?;
        let clean = raw.strip_prefix('\u{FEFF}').unwrap_or(&raw);
        let snippets: Vec<CustomSnippet> = serde_json::from_str(clean)
            .map_err(|e| format!("รูปแบบไฟล์ snippets.json ไม่ถูกต้อง: {e}"))?;
        Ok(SnippetsResponse {
            exists: true,
            path: path_str,
            snippets,
        })
    })
    .await
}

pub async fn save_snippets(
    Json(req): Json<SaveSnippetsRequest>,
) -> AppResult<SaveSnippetsResponse> {
    run_blocking_json(move || {
        let path = snippets_file_path();
        let path_str = path.to_string_lossy().replace('\\', "/");
        let pretty = serde_json::to_string_pretty(&req.snippets)
            .map_err(|e| format!("แปลง JSON ไม่สำเร็จ: {e}"))?;
        std::fs::write(&path, pretty.as_bytes())
            .map_err(|e| format!("บันทึกไฟล์ snippets.json ไม่สำเร็จ: {e}"))?;
        Ok(SaveSnippetsResponse {
            path: path_str,
            count: req.snippets.len(),
        })
    })
    .await
}

// --- RAM Monitor & Spill-to-Disk Settings ---

pub async fn get_resources(State(state): State<AppState>) -> AppResult<ResourceStatusResponse> {
    let conn_arc = state.conn.clone();
    run_blocking_json(move || match conn_arc.try_lock() {
        Ok(conn) => Ok(read_resource_status(&conn)),
        Err(_) => Ok(ResourceStatusResponse {
            busy: true,
            memory_used_bytes: 0,
            temp_used_bytes: 0,
            memory_limit: String::new(),
            temp_directory: String::new(),
            threads: String::new(),
        }),
    })
    .await
}

pub async fn update_resources_config(
    State(state): State<AppState>,
    Json(req): Json<ResourceConfigRequest>,
) -> AppResult<ResourceStatusResponse> {
    let conn_arc = state.conn.clone();
    let cfg_arc = state.resource_cfg.clone();

    let new_cfg = ResourceConfig {
        memory_limit: req
            .memory_limit
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        temp_directory: req
            .temp_directory
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        threads: req.threads,
    };

    run_blocking_json(move || {
        let conn = conn_arc
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        apply_resource_config(&conn, &new_cfg)?;
        if let Ok(mut guard) = cfg_arc.lock() {
            *guard = new_cfg;
        }
        Ok(read_resource_status(&conn))
    })
    .await
}

pub async fn pick_temp_dir() -> Json<PickDirResponse> {
    let picked = tokio::task::spawn_blocking(pick_folder_native)
        .await
        .ok()
        .flatten();
    match picked {
        Some(path) => Json(PickDirResponse {
            cancelled: false,
            path: Some(path),
        }),
        None => Json(PickDirResponse {
            cancelled: true,
            path: None,
        }),
    }
}

// --- WebSocket Lifecycle & Shutdown ---

pub async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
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
        let frame = CloseFrame {
            code: 1000,
            reason: "server_shutdown".into(),
        };
        let _ = socket.send(Message::Close(Some(frame))).await;
    }
}

pub async fn shutdown_server(State(state): State<AppState>) -> StatusCode {
    state.trigger_interrupt();
    let _ = state.shutdown_tx.send(true);
    StatusCode::OK
}
