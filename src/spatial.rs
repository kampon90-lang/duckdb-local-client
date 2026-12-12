use duckdb::Connection;
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use crate::sql::sanitize_view_name;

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

pub fn find_local_spatial_extension() -> Option<String> {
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

pub fn get_spatial_status(conn: &Connection) -> (bool, Option<String>) {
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

pub fn try_load_spatial_offline(conn: &Connection) -> Result<String, String> {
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

pub fn ensure_spatial_loaded(conn: &Connection) -> Result<String, String> {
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

pub fn is_gis_path(path: &str) -> bool {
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

pub fn supports_gdal_encoding_option(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".shp") || lower.ends_with(".dbf") || lower.ends_with(".tab")
}

fn find_sibling_case_insensitive(path: &Path, ext_lower: &str) -> Option<PathBuf> {
    let exact = path.with_extension(ext_lower);
    if exact.is_file() {
        return Some(exact);
    }
    let upper = path.with_extension(ext_lower.to_uppercase());
    if upper.is_file() {
        return Some(upper);
    }
    None
}

pub fn dbf_bytes_look_like_thai_874(slice: &[u8]) -> bool {
    if slice.len() < 32 {
        return false;
    }

    // DBF header byte 29 = Language Driver ID (0x7C = Windows Thai CP874)
    if slice[29] == 0x7C {
        return true;
    }

    let header_len = u16::from_le_bytes([slice[8], slice[9]]) as usize;
    let body = if header_len < slice.len() {
        &slice[header_len..]
    } else {
        &slice[32..]
    };

    let mut non_ascii = 0usize;
    let mut thai_range = 0usize;
    let mut invalid_utf8 = false;

    let mut i = 0usize;
    while i < body.len() {
        let b = body[i];
        if b < 0x80 {
            i += 1;
            continue;
        }

        let seq_len = if (b & 0xE0) == 0xC0 {
            2
        } else if (b & 0xF0) == 0xE0 {
            3
        } else if (b & 0xF8) == 0xF0 {
            4
        } else {
            0
        };

        if seq_len > 0 && i + seq_len > body.len() {
            break;
        }

        if seq_len > 0 && std::str::from_utf8(&body[i..i + seq_len]).is_ok() {
            i += seq_len;
            continue;
        }

        invalid_utf8 = true;
        non_ascii += 1;
        if (0xA1..=0xDA).contains(&b) || (0xDF..=0xFB).contains(&b) {
            thai_range += 1;
        }
        i += 1;
    }

    invalid_utf8 && non_ascii >= 4 && thai_range * 100 >= non_ascii * 70
}

pub fn dbf_looks_like_thai_874(dbf_path: &Path) -> bool {
    let Ok(mut f) = File::open(dbf_path) else {
        return false;
    };
    let mut buf = vec![0u8; 65_536];
    let Ok(n) = f.read(&mut buf) else {
        return false;
    };
    dbf_bytes_look_like_thai_874(&buf[..n])
}

pub fn detect_gis_encoding(path: &str, encoding_pref: Option<&str>) -> Option<String> {
    if !supports_gdal_encoding_option(path) {
        return None;
    }

    let pref = encoding_pref.unwrap_or("auto").trim();
    if pref.eq_ignore_ascii_case("WINDOWS-874")
        || pref.eq_ignore_ascii_case("TIS-620")
        || pref.eq_ignore_ascii_case("CP874")
    {
        return Some("WINDOWS-874".to_string());
    }
    if pref.eq_ignore_ascii_case("UTF-8") || pref.eq_ignore_ascii_case("UTF8") {
        return Some("UTF-8".to_string());
    }

    let p = Path::new(path);
    if let Some(cpg_path) = find_sibling_case_insensitive(p, "cpg") {
        if let Ok(raw) = std::fs::read_to_string(&cpg_path) {
            let enc = raw.trim().to_uppercase();
            if enc.contains("874") || enc.contains("TIS") {
                return Some("WINDOWS-874".to_string());
            }
            if enc.contains("UTF") {
                return Some("UTF-8".to_string());
            }
        }
        return None;
    }

    if let Some(dbf_path) = find_sibling_case_insensitive(p, "dbf") {
        if dbf_looks_like_thai_874(&dbf_path) {
            return Some("WINDOWS-874".to_string());
        }
    }

    None
}

pub fn create_gis_view(
    conn: &Connection,
    path: &str,
    encoding_pref: Option<&str>,
) -> Result<(String, Option<String>), String> {
    let view_name = sanitize_view_name(path);
    let escaped_view = view_name.replace('"', "\"\"");
    let escaped_path = path.replace('\'', "''");
    let chosen_enc = detect_gis_encoding(path, encoding_pref);

    if let Some(ref enc) = chosen_enc {
        let escaped_enc = enc.replace('\'', "''");
        let sql = format!(
            "CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM ST_Read('{escaped_path}', open_options = ['ENCODING={escaped_enc}']);"
        );
        if conn.execute_batch(&sql).is_ok() {
            return Ok((view_name, Some(enc.clone())));
        }
    }

    let fallback_sql = format!(
        "CREATE OR REPLACE VIEW \"{escaped_view}\" AS SELECT * FROM ST_Read('{escaped_path}');"
    );
    conn.execute_batch(&fallback_sql)
        .map_err(|e| e.to_string())?;
    Ok((view_name, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dbf_detects_ldid_0x7c_and_cp874_body() {
        let mut header_ldid = vec![0u8; 32];
        header_ldid[29] = 0x7C;
        assert!(dbf_bytes_look_like_thai_874(&header_ldid));

        // Synthetic DBF with header_len = 32 and CP874 Thai bytes ("กุยบุรี" in TIS-620/CP874)
        let mut cp874 = vec![0u8; 32];
        cp874[8] = 32;
        cp874.extend_from_slice(&[0xA1, 0xD8, 0xC2, 0xBA, 0xD8, 0xC3, 0xD5]);
        assert!(dbf_bytes_look_like_thai_874(&cp874));

        // Synthetic DBF with valid UTF-8 Thai text -> should NOT be flagged as CP874
        let mut utf8 = vec![0u8; 32];
        utf8[8] = 32;
        utf8.extend_from_slice("กุยบุรี ประจวบคีรีขันธ์".as_bytes());
        assert!(!dbf_bytes_look_like_thai_874(&utf8));
    }

    #[test]
    fn detect_gis_encoding_respects_explicit_and_non_dbf() {
        assert_eq!(
            detect_gis_encoding("map.geojson", Some("WINDOWS-874")),
            None
        );
        assert_eq!(
            detect_gis_encoding("map.shp", Some("WINDOWS-874")),
            Some("WINDOWS-874".to_string())
        );
        assert_eq!(
            detect_gis_encoding("map.shp", Some("UTF-8")),
            Some("UTF-8".to_string())
        );
    }

    #[test]
    fn detect_gis_encoding_auto_reads_sibling_dbf_and_cpg() {
        let base = std::env::temp_dir().join(format!("duck_ui_gis_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&base);
        let shp = base.join("province.shp");
        let dbf = base.join("province.dbf");
        let cpg = base.join("province.cpg");

        let mut cp874 = vec![0u8; 32];
        cp874[8] = 32;
        cp874.extend_from_slice(&[0xA1, 0xD8, 0xC2, 0xBA, 0xD8, 0xC3, 0xD5]);
        std::fs::write(&dbf, &cp874).unwrap();
        let _ = std::fs::remove_file(&cpg);

        assert_eq!(
            detect_gis_encoding(shp.to_str().unwrap(), Some("auto")),
            Some("WINDOWS-874".to_string())
        );

        std::fs::write(&cpg, "UTF-8").unwrap();
        assert_eq!(
            detect_gis_encoding(shp.to_str().unwrap(), Some("auto")),
            Some("UTF-8".to_string())
        );

        let _ = std::fs::remove_dir_all(&base);
    }
}
