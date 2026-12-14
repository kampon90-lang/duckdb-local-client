use calamine::{Data, Reader, open_workbook_auto};
use duckdb::{
    Connection, appender_params_from_iter,
    types::{TimeUnit, Value, ValueRef},
};
use rust_xlsxwriter::{Format, Workbook};
use std::collections::HashSet;

use crate::{
    format::{
        GEOMETRY_HINT, civil_from_days, date32_to_excel_serial, days_from_civil, format_date32,
        format_timestamp, format_value_ref, maybe_wrap_complex_columns_sql,
        timestamp_to_excel_serial,
    },
    sql::{sanitize_identifier, sanitize_view_name},
};

pub fn is_excel_path(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".xlsx")
        || lower.ends_with(".xls")
        || lower.ends_with(".xlsb")
        || lower.ends_with(".ods")
}

pub fn truncate_excel_cell(s: &str) -> String {
    const MAX_CHARS: usize = 32_767;
    if s.chars().count() <= MAX_CHARS {
        return s.to_string();
    }
    let suffix = "...[truncated]";
    let keep = MAX_CHARS - suffix.len();
    let mut out: String = s.chars().take(keep).collect();
    out.push_str(suffix);
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InferredColType {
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

pub fn excel_serial_to_unix_days_and_secs(serial: f64) -> Option<(i64, i64)> {
    if !serial.is_finite() || serial < 1.0 {
        return None;
    }

    let mut days = serial.floor() as i64;
    let frac = serial - (days as f64);
    let mut total_secs = (frac * 86_400.0).round() as i64;
    if total_secs >= 86_400 {
        days += 1;
        total_secs -= 86_400;
    }

    // Excel's 1900 leap-year bug treats 1900-02-29 (serial 60) as a valid day.
    // Serial 1 = 1900-01-01 (-25567), 59 = 1900-02-28 (-25509), 61 = 1900-03-01 (-25508).
    let unix_days = if days >= 61 {
        days - 25_569
    } else {
        days - 25_568
    };

    Some((unix_days, total_secs))
}

pub fn excel_serial_to_iso(serial: f64) -> (String, bool) {
    if !serial.is_finite() {
        return (String::new(), false);
    }
    if serial < 0.0 {
        return (serial.to_string(), false);
    }
    if serial < 1.0 {
        let total_secs = (serial * 86_400.0).round() as u32;
        let clamped = total_secs.min(86_399);
        let h = clamped / 3600;
        let m = (clamped % 3600) / 60;
        let s = clamped % 60;
        return (format!("{h:02}:{m:02}:{s:02}"), true);
    }

    let Some((unix_days, total_secs)) = excel_serial_to_unix_days_and_secs(serial) else {
        return (String::new(), false);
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

fn parse_iso_date32(raw: &str) -> Option<i32> {
    let s = raw.trim();
    let date_part = s.split([' ', 'T']).next()?;
    let mut parts = date_part.split('-');
    let y: i64 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let d: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let days = days_from_civil(y, m, d);
    // Reject impossible calendar dates like 2024-02-31
    if civil_from_days(days) != (y, m, d) {
        return None;
    }
    i32::try_from(days).ok()
}

fn parse_iso_timestamp_micros(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let (date_part, time_part_opt) = match s.find([' ', 'T']) {
        Some(idx) => (&s[..idx], Some(&s[idx + 1..])),
        None => (s, None),
    };
    let days = i64::from(parse_iso_date32(date_part)?);
    let mut secs_of_day: i64 = 0;
    let mut micros_frac: i64 = 0;

    if let Some(t_raw) = time_part_opt {
        let t_clean = t_raw.trim_end_matches('Z');
        let (hms, frac_opt) = match t_clean.split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (t_clean, None),
        };
        let mut tparts = hms.split(':');
        let h: i64 = tparts.next()?.parse().ok()?;
        let m: i64 = tparts.next()?.parse().ok()?;
        let sec: i64 = tparts.next().unwrap_or("0").parse().ok()?;
        if !(0..=23).contains(&h) || !(0..=59).contains(&m) || !(0..=59).contains(&sec) {
            return None;
        }
        secs_of_day = h * 3600 + m * 60 + sec;
        if let Some(frac) = frac_opt {
            let digits: String = frac
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .take(6)
                .collect();
            if !digits.is_empty() {
                let padded = format!("{digits:0<6}");
                micros_frac = padded.parse().ok()?;
            }
        }
    }

    days.checked_mul(86_400_000_000)?
        .checked_add(secs_of_day * 1_000_000)?
        .checked_add(micros_frac)
}

pub fn cell_to_display_string(cell: &Data) -> String {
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

pub fn infer_column_type(rows: &[&[Data]], col_idx: usize) -> InferredColType {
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
                if s >= 1.0 && s.is_finite() {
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
            Data::DateTimeIso(s) => {
                if s.contains('T') || s.contains(' ') {
                    if parse_iso_timestamp_micros(s).is_some() {
                        InferredColType::Timestamp
                    } else {
                        InferredColType::Varchar
                    }
                } else if parse_iso_date32(s).is_some() {
                    InferredColType::Date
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

fn convert_cell_to_date_value(cell: &Data) -> Option<Value> {
    match cell {
        Data::DateTime(dt) => {
            let (unix_days, _) = excel_serial_to_unix_days_and_secs(dt.as_f64())?;
            i32::try_from(unix_days).ok().map(Value::Date32)
        }
        Data::DateTimeIso(s) | Data::String(s) => parse_iso_date32(s).map(Value::Date32),
        _ => None,
    }
}

fn convert_cell_to_timestamp_value(cell: &Data) -> Option<Value> {
    match cell {
        Data::DateTime(dt) => {
            let (unix_days, secs) = excel_serial_to_unix_days_and_secs(dt.as_f64())?;
            let micros = unix_days
                .checked_mul(86_400_000_000)?
                .checked_add(secs * 1_000_000)?;
            Some(Value::Timestamp(TimeUnit::Microsecond, micros))
        }
        Data::DateTimeIso(s) | Data::String(s) => {
            parse_iso_timestamp_micros(s).map(|us| Value::Timestamp(TimeUnit::Microsecond, us))
        }
        _ => None,
    }
}

pub struct ExcelImportResult {
    pub tables: Vec<String>,
    pub total_rows: usize,
    pub warnings: Vec<String>,
}

pub fn import_excel_workbook(conn: &Connection, path: &str) -> Result<ExcelImportResult, String> {
    let mut workbook =
        open_workbook_auto(path).map_err(|e| format!("ไม่สามารถเปิดไฟล์ Excel ({path}): {e}"))?;
    let sheet_names = workbook.sheet_names().to_vec();
    let multi_sheet = sheet_names.len() > 1;
    let base_stem = sanitize_view_name(path);

    let mut created_tables = Vec::new();
    let mut total_rows = 0usize;
    let mut warnings = Vec::new();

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

        // สร้างตารางด้วยชนิด DATE / TIMESTAMP โดยตรงตั้งแต่ต้น (ไม่ต้อง ALTER TABLE ทีหลัง)
        let col_defs: Vec<String> = headers
            .iter()
            .zip(col_types.iter())
            .map(|(name, ty)| {
                let esc_col = name.replace('"', "\"\"");
                let sql_ty = match ty {
                    InferredColType::Bool => "BOOLEAN",
                    InferredColType::BigInt => "BIGINT",
                    InferredColType::Double => "DOUBLE",
                    InferredColType::Date => "DATE",
                    InferredColType::Timestamp => "TIMESTAMP",
                    InferredColType::Empty | InferredColType::Varchar => "VARCHAR",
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

        let mut invalid_date_counts = vec![0usize; col_count];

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
                        InferredColType::Date => match convert_cell_to_date_value(cell) {
                            Some(val) => val,
                            None => {
                                invalid_date_counts[i] += 1;
                                Value::Null
                            }
                        },
                        InferredColType::Timestamp => match convert_cell_to_timestamp_value(cell) {
                            Some(val) => val,
                            None => {
                                invalid_date_counts[i] += 1;
                                Value::Null
                            }
                        },
                        InferredColType::Empty | InferredColType::Varchar => {
                            Value::Text(cell_to_display_string(cell))
                        }
                    };
                    row_vals.push(v);
                }

                app.append_row(appender_params_from_iter(row_vals.iter()))
                    .map_err(|e| format!("เพิ่มแถวในตาราง {table_name} ไม่สำเร็จ: {e}"))?;
            }
            app.flush()
                .map_err(|e| format!("Flush ข้อมูลตาราง {table_name} ไม่สำเร็จ: {e}"))?;
        }

        for (i, &bad_cnt) in invalid_date_counts.iter().enumerate() {
            if bad_cnt > 0 {
                warnings.push(format!(
                    "คอลัมน์ \"{}\" (ตาราง {}) มี {bad_cnt} ค่าที่แปลงเป็นวันที่ไม่ได้จึงตั้งเป็น NULL",
                    headers[i], table_name
                ));
            }
        }

        total_rows += data_rows.len();
        created_tables.push(table_name);
    }

    Ok(ExcelImportResult {
        tables: created_tables,
        total_rows,
        warnings,
    })
}

pub fn sanitize_excel_sheet_name(raw: &str, used_lower: &mut HashSet<String>) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '\\' | '/' | '?' | '*' | '[' | ']' | ':' => '_',
            _ => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('\'').trim();
    let base = if trimmed.is_empty() { "Sheet" } else { trimmed };

    let trunc = |s: &str, max_chars: usize| -> String { s.chars().take(max_chars).collect() };

    let mut candidate = trunc(base, 31);
    let mut suffix = 2usize;
    while !used_lower.insert(candidate.to_lowercase()) {
        let tag = format!("_{suffix}");
        let max_base = 31usize.saturating_sub(tag.len());
        candidate = format!("{}{tag}", trunc(base, max_base));
        suffix += 1;
    }
    candidate
}

fn write_query_to_worksheet(
    conn: &Connection,
    target_sql: &str,
    worksheet: &mut rust_xlsxwriter::Worksheet,
    header_fmt: &Format,
    date_fmt: &Format,
    ts_fmt: &Format,
) -> Result<usize, String> {
    const MAX_EXCEL_DATA_ROWS: usize = 1_048_575;
    const MAX_EXCEL_COLS: usize = 16_384;
    const MAX_SAFE_INT_F64: i64 = 9_007_199_254_740_991;

    let exec_sql = maybe_wrap_complex_columns_sql(conn, target_sql);
    let mut stmt = conn.prepare(&exec_sql).map_err(|e| e.to_string())?;
    let mut rows_iter = stmt.query([]).map_err(|e| e.to_string())?;

    let col_count = rows_iter.as_ref().map(|s| s.column_count()).unwrap_or(0);
    if col_count == 0 {
        return Err("ไม่มีคอลัมน์สำหรับส่งออกเป็น Excel (.xlsx)".into());
    }
    if col_count > MAX_EXCEL_COLS {
        return Err(format!(
            "จำนวนคอลัมน์ ({col_count}) เกินขีดจำกัดของ Excel ({MAX_EXCEL_COLS} คอลัมน์)"
        ));
    }

    let columns: Vec<String> = (0..col_count)
        .map(|i| {
            rows_iter
                .as_ref()
                .and_then(|s| s.column_name(i).ok())
                .map(|name| name.to_string())
                .unwrap_or_else(|| format!("col_{i}"))
        })
        .collect();

    for (c, col_name) in columns.iter().enumerate() {
        worksheet
            .write_string_with_format(0, c as u16, col_name.as_str(), header_fmt)
            .map_err(|e| format!("เขียนหัวตาราง Excel ไม่สำเร็จ: {e}"))?;
    }
    let _ = worksheet.set_freeze_panes(1, 0);

    let mut data_row_count: usize = 0;
    while let Some(row) = rows_iter.next().map_err(|e| e.to_string())? {
        if data_row_count >= MAX_EXCEL_DATA_ROWS {
            return Err(format!(
                "ข้อมูลมีมากกว่า {MAX_EXCEL_DATA_ROWS} แถว ซึ่งเกินขีดจำกัดของไฟล์ Excel (.xlsx) กรุณา Export เป็น .csv หรือ .parquet แทน"
            ));
        }
        let excel_row = (data_row_count + 1) as u32;

        for c in 0..col_count {
            let col_idx = c as u16;
            match row.get_ref(c) {
                Ok(ValueRef::Null) => {}
                Ok(ValueRef::Boolean(v)) => {
                    worksheet
                        .write_boolean(excel_row, col_idx, v)
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::TinyInt(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::SmallInt(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::Int(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::BigInt(v)) => {
                    if (-MAX_SAFE_INT_F64..=MAX_SAFE_INT_F64).contains(&v) {
                        worksheet
                            .write_number(excel_row, col_idx, v as f64)
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, v.to_string())
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::UTinyInt(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::USmallInt(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::UInt(v)) => {
                    worksheet
                        .write_number(excel_row, col_idx, f64::from(v))
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::UBigInt(v)) => {
                    if v <= MAX_SAFE_INT_F64 as u64 {
                        worksheet
                            .write_number(excel_row, col_idx, v as f64)
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, v.to_string())
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::Float(v)) => {
                    if v.is_finite() {
                        worksheet
                            .write_number(excel_row, col_idx, f64::from(v))
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, v.to_string())
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::Double(v)) => {
                    if v.is_finite() {
                        worksheet
                            .write_number(excel_row, col_idx, v)
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, v.to_string())
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::Decimal(v)) => {
                    let s = v.to_string();
                    if s.len() <= 15 {
                        if let Ok(n) = s.parse::<f64>() {
                            if n.is_finite() {
                                worksheet
                                    .write_number(excel_row, col_idx, n)
                                    .map_err(|e| e.to_string())?;
                                continue;
                            }
                        }
                    }
                    worksheet
                        .write_string(excel_row, col_idx, s)
                        .map_err(|e| e.to_string())?;
                }
                Ok(ValueRef::Date32(days)) => {
                    if let Some(serial) = date32_to_excel_serial(days) {
                        worksheet
                            .write_number_with_format(excel_row, col_idx, serial, date_fmt)
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, format_date32(days))
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::Timestamp(unit, val)) => {
                    if let Some(serial) = timestamp_to_excel_serial(unit, val) {
                        worksheet
                            .write_number_with_format(excel_row, col_idx, serial, ts_fmt)
                            .map_err(|e| e.to_string())?;
                    } else {
                        worksheet
                            .write_string(excel_row, col_idx, format_timestamp(unit, val))
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok(ValueRef::Text(bytes)) => {
                    let s = String::from_utf8_lossy(bytes);
                    let safe = truncate_excel_cell(&s);
                    worksheet
                        .write_string(excel_row, col_idx, safe)
                        .map_err(|e| e.to_string())?;
                }
                Ok(other) => {
                    let safe = truncate_excel_cell(&format_value_ref(other));
                    worksheet
                        .write_string(excel_row, col_idx, safe)
                        .map_err(|e| e.to_string())?;
                }
                Err(_) => {
                    let fallback = row
                        .get::<_, String>(c)
                        .unwrap_or_else(|_| GEOMETRY_HINT.to_string());
                    let safe = truncate_excel_cell(&fallback);
                    worksheet
                        .write_string(excel_row, col_idx, safe)
                        .map_err(|e| e.to_string())?;
                }
            }
        }

        data_row_count += 1;
    }

    Ok(data_row_count)
}

pub fn export_to_xlsx(conn: &Connection, target_sql: &str, path: &str) -> Result<usize, String> {
    let mut workbook = Workbook::new();
    let worksheet = workbook.add_worksheet();
    let header_fmt = Format::new().set_bold();
    let date_fmt = Format::new().set_num_format("yyyy-mm-dd");
    let ts_fmt = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");

    let rows =
        write_query_to_worksheet(conn, target_sql, worksheet, &header_fmt, &date_fmt, &ts_fmt)?;
    workbook
        .save(path)
        .map_err(|e| format!("บันทึกไฟล์ Excel (.xlsx) ไม่สำเร็จ: {e}"))?;
    Ok(rows)
}

pub fn export_multi_sheet_xlsx(
    conn: &Connection,
    sheets: &[(String, String)],
    path: &str,
) -> Result<(usize, usize), String> {
    if sheets.is_empty() {
        return Err("กรุณาเลือกอย่างน้อย 1 ตาราง/คิวรีสำหรับส่งออก".into());
    }

    let mut workbook = Workbook::new();
    let header_fmt = Format::new().set_bold();
    let date_fmt = Format::new().set_num_format("yyyy-mm-dd");
    let ts_fmt = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
    let mut used_names = HashSet::new();
    let mut total_rows = 0usize;

    for (raw_name, sql) in sheets {
        let safe_name = sanitize_excel_sheet_name(raw_name, &mut used_names);
        let worksheet = workbook.add_worksheet();
        worksheet
            .set_name(&safe_name)
            .map_err(|e| format!("ตั้งชื่อชีต \"{safe_name}\" ไม่สำเร็จ: {e}"))?;
        let written =
            write_query_to_worksheet(conn, sql, worksheet, &header_fmt, &date_fmt, &ts_fmt)
                .map_err(|e| format!("ชีต \"{safe_name}\": {e}"))?;
        total_rows += written;
    }

    workbook
        .save(path)
        .map_err(|e| format!("บันทึกไฟล์ Excel (.xlsx) ไม่สำเร็จ: {e}"))?;
    Ok((sheets.len(), total_rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use calamine::{ExcelDateTime, ExcelDateTimeType};

    #[test]
    fn excel_serial_edge_cases() {
        assert_eq!(excel_serial_to_iso(1.0), ("1900-01-01".into(), false));
        assert_eq!(excel_serial_to_iso(59.0), ("1900-02-28".into(), false));
        // Serial 60 is Excel's non-existent 1900-02-29; maps cleanly to 1900-03-01
        assert_eq!(excel_serial_to_iso(60.0), ("1900-03-01".into(), false));
        assert_eq!(excel_serial_to_iso(61.0), ("1900-03-01".into(), false));
        assert_eq!(excel_serial_to_iso(45_000.0), ("2023-03-15".into(), false));
        assert_eq!(
            excel_serial_to_iso(45_413.5),
            ("2024-05-01 12:00:00".into(), true)
        );
        // Time-only values (< 1.0)
        assert_eq!(excel_serial_to_iso(0.25), ("06:00:00".into(), true));
        assert_eq!(excel_serial_to_iso(0.75), ("18:00:00".into(), true));
    }

    #[test]
    fn infer_column_types_covers_mixed_and_temporal() {
        let r1 = vec![
            Data::Int(1),
            Data::Bool(true),
            Data::DateTime(ExcelDateTime::new(
                45_413.0,
                ExcelDateTimeType::DateTime,
                false,
            )),
            Data::Empty,
        ];
        let r2 = vec![
            Data::Float(2.5),
            Data::Empty,
            Data::DateTime(ExcelDateTime::new(
                45_413.5,
                ExcelDateTimeType::DateTime,
                false,
            )),
            Data::Empty,
        ];
        let rows: Vec<&[Data]> = vec![r1.as_slice(), r2.as_slice()];

        assert_eq!(infer_column_type(&rows, 0), InferredColType::Double);
        assert_eq!(infer_column_type(&rows, 1), InferredColType::Bool);
        assert_eq!(infer_column_type(&rows, 2), InferredColType::Timestamp);
        assert_eq!(infer_column_type(&rows, 3), InferredColType::Empty);

        let d_only = vec![r1.as_slice()];
        assert_eq!(infer_column_type(&d_only, 2), InferredColType::Date);
    }

    #[test]
    fn truncate_excel_cell_respects_32767_limit() {
        let short = "ภาษาไทย";
        assert_eq!(truncate_excel_cell(short), short);

        let long = "ก".repeat(40_000);
        let out = truncate_excel_cell(&long);
        assert_eq!(out.chars().count(), 32_767);
        assert!(out.ends_with("...[truncated]"));
    }

    #[test]
    fn export_to_xlsx_writes_dates_and_complex_types() {
        let conn = Connection::open_in_memory().unwrap();
        let out_path =
            std::env::temp_dir().join(format!("duck_ui_xlsx_test_{}.xlsx", std::process::id()));
        let sql = "SELECT DATE '2024-05-01' d, TIMESTAMP '2024-05-01 13:45:00' ts, INTERVAL 3 DAY i, [1,2,3] l, {'a': 1} s, 170141183460469231731687303715884105727::HUGEINT h";
        let rows = export_to_xlsx(&conn, sql, out_path.to_str().unwrap()).unwrap();
        assert_eq!(rows, 1);
        assert!(out_path.is_file());
        let _ = std::fs::remove_file(&out_path);
    }

    #[test]
    fn sanitize_excel_sheet_name_deduplicates_and_cleans() {
        let mut used = HashSet::new();
        assert_eq!(
            sanitize_excel_sheet_name("รายงาน:2026/01[A]", &mut used),
            "รายงาน_2026_01_A_"
        );
        assert_eq!(
            sanitize_excel_sheet_name("รายงาน:2026/01[A]", &mut used),
            "รายงาน_2026_01_A__2"
        );
        let long = sanitize_excel_sheet_name(&"a".repeat(50), &mut used);
        assert_eq!(long.chars().count(), 31);
    }

    #[test]
    fn export_multi_sheet_xlsx_writes_multiple_tabs() {
        let conn = Connection::open_in_memory().unwrap();
        let out_path =
            std::env::temp_dir().join(format!("duck_ui_multi_xlsx_{}.xlsx", std::process::id()));
        let sheets = vec![
            ("Summary".to_string(), "SELECT 1 AS a, 'x' AS b".to_string()),
            (
                "Details".to_string(),
                "SELECT DATE '2024-05-01' AS d, 99 AS n".to_string(),
            ),
        ];
        let (cnt, rows) =
            export_multi_sheet_xlsx(&conn, &sheets, out_path.to_str().unwrap()).unwrap();
        assert_eq!(cnt, 2);
        assert_eq!(rows, 2);
        assert!(out_path.is_file());
        let _ = std::fs::remove_file(&out_path);
    }
}
