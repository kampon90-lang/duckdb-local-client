use duckdb::{
    Connection,
    types::{TimeUnit, ValueRef},
};
use std::collections::HashSet;

use crate::sql::{can_wrap_as_subquery, first_sql_keyword};

pub const GEOMETRY_HINT: &str = "<GEOMETRY: ใช้ ST_AsWKT(col)>";

/// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01 -> (year, month, day)).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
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

/// Howard Hinnant's days-from-civil algorithm ((year, month, day) -> days since 1970-01-01).
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

pub fn format_date32(days: i32) -> String {
    let (y, m, d) = civil_from_days(i64::from(days));
    if y < 0 {
        format!("-{:04}-{m:02}-{d:02}", y.unsigned_abs())
    } else {
        format!("{y:04}-{m:02}-{d:02}")
    }
}

pub fn time_unit_to_nanos(unit: TimeUnit, val: i64) -> i128 {
    let v = i128::from(val);
    match unit {
        TimeUnit::Second => v * 1_000_000_000,
        TimeUnit::Millisecond => v * 1_000_000,
        TimeUnit::Microsecond => v * 1_000,
        TimeUnit::Nanosecond => v,
    }
}

fn format_hms_nanos(total_nanos: i128) -> String {
    let neg = total_nanos < 0;
    let abs_ns = total_nanos.unsigned_abs();
    let total_secs = abs_ns / 1_000_000_000;
    let frac_ns = (abs_ns % 1_000_000_000) as u32;
    let h = total_secs / 3600;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    let sign = if neg { "-" } else { "" };

    if frac_ns == 0 {
        format!("{sign}{h:02}:{m:02}:{s:02}")
    } else {
        let frac = format!("{frac_ns:09}");
        let trimmed = frac.trim_end_matches('0');
        format!("{sign}{h:02}:{m:02}:{s:02}.{trimmed}")
    }
}

pub fn format_time64(unit: TimeUnit, val: i64) -> String {
    format_hms_nanos(time_unit_to_nanos(unit, val))
}

pub fn format_timestamp(unit: TimeUnit, val: i64) -> String {
    const NANOS_PER_DAY: i128 = 86_400_000_000_000;
    let total_ns = time_unit_to_nanos(unit, val);
    let days = total_ns.div_euclid(NANOS_PER_DAY) as i64;
    let day_ns = total_ns.rem_euclid(NANOS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    let date_part = if y < 0 {
        format!("-{:04}-{m:02}-{d:02}", y.unsigned_abs())
    } else {
        format!("{y:04}-{m:02}-{d:02}")
    };
    let time_part = format_hms_nanos(day_ns);
    format!("{date_part} {time_part}")
}

pub fn format_interval(months: i32, days: i32, nanos: i64) -> String {
    let mut parts: Vec<String> = Vec::new();

    if months != 0 {
        let years = months / 12;
        let rem_months = months % 12;
        if years != 0 {
            let unit = if years.abs() == 1 { "year" } else { "years" };
            parts.push(format!("{years} {unit}"));
        }
        if rem_months != 0 {
            let unit = if rem_months.abs() == 1 {
                "month"
            } else {
                "months"
            };
            parts.push(format!("{rem_months} {unit}"));
        }
    }

    if days != 0 {
        let unit = if days.abs() == 1 { "day" } else { "days" };
        parts.push(format!("{days} {unit}"));
    }

    if nanos != 0 || parts.is_empty() {
        parts.push(format_hms_nanos(i128::from(nanos)));
    }

    parts.join(" ")
}

/// Converts Unix days (days since 1970-01-01) to an Excel serial date.
/// Returns `None` for dates prior to 1900-01-01 (unsupported by Excel serials).
pub fn date32_to_excel_serial(days: i32) -> Option<f64> {
    let ud = i64::from(days);
    // 1900-01-01 = unix day -25567 -> Excel serial 1
    // 1900-03-01 = unix day -25508 -> Excel serial 61 (accounts for Excel's fake 1900-02-29)
    if ud < -25_567 {
        return None;
    }
    let serial = if ud >= -25_508 {
        ud + 25_569
    } else {
        ud + 25_568
    };
    Some(serial as f64)
}

/// Converts a DuckDB timestamp to an Excel serial datetime (`f64`).
/// Returns `None` for timestamps prior to 1900-01-01.
pub fn timestamp_to_excel_serial(unit: TimeUnit, val: i64) -> Option<f64> {
    const NANOS_PER_DAY: i128 = 86_400_000_000_000;
    let total_ns = time_unit_to_nanos(unit, val);
    let ud = total_ns.div_euclid(NANOS_PER_DAY) as i64;
    if ud < -25_567 {
        return None;
    }
    let day_ns = total_ns.rem_euclid(NANOS_PER_DAY) as f64;
    let base_serial = if ud >= -25_508 {
        ud + 25_569
    } else {
        ud + 25_568
    };
    Some((base_serial as f64) + (day_ns / (NANOS_PER_DAY as f64)))
}

pub fn format_value_ref(val: ValueRef<'_>) -> String {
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
        ValueRef::Date32(days) => format_date32(days),
        ValueRef::Time64(unit, v) => format_time64(unit, v),
        ValueRef::Timestamp(unit, v) => format_timestamp(unit, v),
        ValueRef::Interval {
            months,
            days,
            nanos,
        } => format_interval(months, days, nanos),
        other => format!("{other:?}"),
    }
}

fn needs_sql_varchar_cast(data_type: &str) -> bool {
    let up = data_type.trim().to_ascii_uppercase();
    if up.contains("GEOMETRY") {
        return false;
    }
    up.contains("LIST")
        || up.contains("[]")
        || up.contains("STRUCT")
        || up.contains("MAP")
        || up.contains("ENUM")
        || up.contains("UNION")
        || up.contains("UUID")
        || up.contains("WITH TIME ZONE")
        || up.contains("TIMESTAMPTZ")
        || up.contains("TIMETZ")
        || up.contains("UHUGEINT")
        || up == "BIT"
}

/// Returns the DuckDB SQL type name corresponding to a non-null `ValueRef`.
/// Used as a fallback when `DESCRIBE` is unavailable for a statement.
pub fn value_ref_sql_type(val: &ValueRef<'_>) -> Option<&'static str> {
    match val {
        ValueRef::Null => None,
        ValueRef::Boolean(_) => Some("BOOLEAN"),
        ValueRef::TinyInt(_) => Some("TINYINT"),
        ValueRef::SmallInt(_) => Some("SMALLINT"),
        ValueRef::Int(_) => Some("INTEGER"),
        ValueRef::BigInt(_) => Some("BIGINT"),
        ValueRef::HugeInt(_) => Some("HUGEINT"),
        ValueRef::UTinyInt(_) => Some("UTINYINT"),
        ValueRef::USmallInt(_) => Some("USMALLINT"),
        ValueRef::UInt(_) => Some("UINTEGER"),
        ValueRef::UBigInt(_) => Some("UBIGINT"),
        ValueRef::Float(_) => Some("FLOAT"),
        ValueRef::Double(_) => Some("DOUBLE"),
        ValueRef::Decimal(_) => Some("DECIMAL"),
        ValueRef::Text(_) => Some("VARCHAR"),
        ValueRef::Blob(_) => Some("BLOB"),
        ValueRef::Date32(_) => Some("DATE"),
        ValueRef::Time64(_, _) => Some("TIME"),
        ValueRef::Timestamp(_, _) => Some("TIMESTAMP"),
        ValueRef::Interval { .. } => Some("INTERVAL"),
        _ => None,
    }
}

fn describe_columns_from_sql(conn: &Connection, desc_sql: &str) -> Option<Vec<(String, String)>> {
    let mut stmt = conn.prepare(desc_sql).ok()?;
    let mut rows = stmt.query([]).ok()?;
    let mut cols: Vec<(String, String)> = Vec::new();
    while let Ok(Some(row)) = rows.next() {
        let name = row.get::<_, String>(0).ok()?;
        let dtype = row.get::<_, String>(1).ok()?;
        cols.push((name, dtype));
    }
    if cols.is_empty() { None } else { Some(cols) }
}

/// Inspects the query schema via `DESCRIBE`, returning `(exec_sql, column_types)`.
/// If any column has a complex DuckDB type (LIST, STRUCT, MAP, ENUM, UNION, UUID,
/// TIMESTAMPTZ, TIMETZ, UHUGEINT, BIT), `exec_sql` wraps the query so DuckDB formats
/// those columns to VARCHAR cleanly while `column_types` preserves the original SQL types.
pub fn prepare_display_sql_and_types(conn: &Connection, sql: &str) -> (String, Vec<String>) {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !can_wrap_as_subquery(trimmed) {
        let is_describable = matches!(
            first_sql_keyword(trimmed).as_deref(),
            Some("SUMMARIZE" | "SHOW")
        );
        if is_describable {
            let desc_sql = format!("DESCRIBE {trimmed}");
            if let Some(cols) = describe_columns_from_sql(conn, &desc_sql) {
                let col_types = cols.into_iter().map(|(_, dtype)| dtype).collect();
                return (sql.to_string(), col_types);
            }
        }
        return (sql.to_string(), Vec::new());
    }

    let desc_sql = format!("DESCRIBE SELECT * FROM (\n{trimmed}\n) AS __duck_ui_desc__");
    let Some(cols) = describe_columns_from_sql(conn, &desc_sql) else {
        return (sql.to_string(), Vec::new());
    };

    let mut seen_lower: HashSet<String> = HashSet::new();
    let mut can_project_by_name = true;
    let mut any_needs_cast = false;

    for (name, dtype) in &cols {
        if name.is_empty() || !seen_lower.insert(name.to_lowercase()) {
            // Duplicate or empty column names cannot be projected unambiguously by name.
            can_project_by_name = false;
        }
        if needs_sql_varchar_cast(dtype) {
            any_needs_cast = true;
        }
    }

    let col_types: Vec<String> = cols.iter().map(|(_, dtype)| dtype.clone()).collect();

    if !any_needs_cast || !can_project_by_name {
        return (sql.to_string(), col_types);
    }

    let projections: Vec<String> = cols
        .iter()
        .map(|(name, dtype)| {
            let esc = name.replace('"', "\"\"");
            if needs_sql_varchar_cast(dtype) {
                format!("CAST(\"{esc}\" AS VARCHAR) AS \"{esc}\"")
            } else {
                format!("\"{esc}\"")
            }
        })
        .collect();

    let wrapped = format!(
        "SELECT {} FROM (\n{trimmed}\n) AS __duck_ui_fmt__",
        projections.join(", ")
    );
    (wrapped, col_types)
}

/// Convenience wrapper returning only the display-formatted SQL string.
pub fn maybe_wrap_complex_columns_sql(conn: &Connection, sql: &str) -> String {
    prepare_display_sql_and_types(conn, sql).0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_date_and_timestamp_and_time() {
        assert_eq!(format_date32(0), "1970-01-01");
        assert_eq!(format_date32(19_844), "2024-05-01");
        assert_eq!(format_date32(-1), "1969-12-31");

        // 2024-05-01 13:45:00 in microseconds since 1970-01-01
        let micros = (19_844i64 * 86_400 + 13 * 3600 + 45 * 60) * 1_000_000;
        assert_eq!(
            format_timestamp(TimeUnit::Microsecond, micros),
            "2024-05-01 13:45:00"
        );
        assert_eq!(
            format_time64(
                TimeUnit::Microsecond,
                (9 * 3600 + 5 * 60 + 3) * 1_000_000 + 250_000
            ),
            "09:05:03.25"
        );
    }

    #[test]
    fn format_interval_variants() {
        assert_eq!(format_interval(0, 3, 0), "3 days");
        assert_eq!(
            format_interval(14, 1, 3_661_000_000_000),
            "1 year 2 months 1 day 01:01:01"
        );
        assert_eq!(format_interval(0, 0, 0), "00:00:00");
    }

    #[test]
    fn excel_serial_conversion_matches_1900_calendar() {
        assert_eq!(date32_to_excel_serial(19_844), Some(45_413.0));
        assert_eq!(date32_to_excel_serial(-25_567), Some(1.0));
        assert_eq!(date32_to_excel_serial(-25_568), None);
    }

    #[test]
    fn complex_types_render_cleanly_via_duckdb() {
        let conn = Connection::open_in_memory().unwrap();
        let sql = "SELECT DATE '2024-05-01' d, TIMESTAMP '2024-05-01 13:45:00' ts, INTERVAL 3 DAY i, [1,2,3] l, {'a': 1} s, 170141183460469231731687303715884105727::HUGEINT h";
        let wrapped = maybe_wrap_complex_columns_sql(&conn, sql);
        let mut stmt = conn.prepare(&wrapped).unwrap();
        let mut rows = stmt.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(format_value_ref(row.get_ref(0).unwrap()), "2024-05-01");
        assert_eq!(
            format_value_ref(row.get_ref(1).unwrap()),
            "2024-05-01 13:45:00"
        );
        assert_eq!(format_value_ref(row.get_ref(2).unwrap()), "3 days");
        assert_eq!(format_value_ref(row.get_ref(3).unwrap()), "[1, 2, 3]");
        assert_eq!(format_value_ref(row.get_ref(4).unwrap()), "{'a': 1}");
        assert_eq!(
            format_value_ref(row.get_ref(5).unwrap()),
            "170141183460469231731687303715884105727"
        );
    }

    #[test]
    fn prepare_display_preserves_original_column_types() {
        let conn = Connection::open_in_memory().unwrap();
        let sql = "SELECT 'hi' AS name, 42::BIGINT AS id, DATE '2024-05-01' AS dt, [1, 2] AS tags";
        let (wrapped, col_types) = prepare_display_sql_and_types(&conn, sql);
        assert!(wrapped.contains("CAST(\"tags\" AS VARCHAR)"));
        assert_eq!(col_types, vec!["VARCHAR", "BIGINT", "DATE", "INTEGER[]"]);
    }
}
