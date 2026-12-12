use duckdb::Connection;
use std::path::Path;

fn parse_dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let mut j = start + 1;
    while j < bytes.len() {
        let b = bytes[j];
        if b == b'$' {
            return Some(j + 1);
        }
        if j == start + 1 {
            if !(b.is_ascii_alphabetic() || b == b'_') {
                return None;
            }
        } else if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        j += 1;
    }
    None
}

pub fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut current = String::new();
    let bytes = sql.as_bytes();
    let mut i = 0usize;

    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut block_comment_depth: usize = 0;
    let mut dollar_tag: Option<String> = None;

    while i < bytes.len() {
        let rest = &sql[i..];
        let c = rest.chars().next().unwrap();
        let clen = c.len_utf8();

        if in_line_comment {
            current.push(c);
            i += clen;
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }

        if block_comment_depth > 0 {
            if c == '/' && bytes.get(i + 1) == Some(&b'*') {
                current.push_str("/*");
                i += 2;
                block_comment_depth += 1;
            } else if c == '*' && bytes.get(i + 1) == Some(&b'/') {
                current.push_str("*/");
                i += 2;
                block_comment_depth -= 1;
            } else {
                current.push(c);
                i += clen;
            }
            continue;
        }

        if let Some(ref tag) = dollar_tag {
            if rest.starts_with(tag.as_str()) {
                current.push_str(tag);
                i += tag.len();
                dollar_tag = None;
            } else {
                current.push(c);
                i += clen;
            }
            continue;
        }

        if in_single {
            current.push(c);
            i += clen;
            if c == '\'' {
                if bytes.get(i) == Some(&b'\'') {
                    current.push('\'');
                    i += 1;
                } else {
                    in_single = false;
                }
            }
            continue;
        }

        if in_double {
            current.push(c);
            i += clen;
            if c == '"' {
                if bytes.get(i) == Some(&b'"') {
                    current.push('"');
                    i += 1;
                } else {
                    in_double = false;
                }
            }
            continue;
        }

        if c == '-' && bytes.get(i + 1) == Some(&b'-') {
            current.push_str("--");
            i += 2;
            in_line_comment = true;
        } else if c == '/' && bytes.get(i + 1) == Some(&b'*') {
            current.push_str("/*");
            i += 2;
            block_comment_depth = 1;
        } else if c == '\'' {
            current.push(c);
            i += clen;
            in_single = true;
        } else if c == '"' {
            current.push(c);
            i += clen;
            in_double = true;
        } else if c == '$' {
            if let Some(end) = parse_dollar_tag(bytes, i) {
                let tag = sql[i..end].to_string();
                current.push_str(&tag);
                i = end;
                dollar_tag = Some(tag);
            } else {
                current.push(c);
                i += clen;
            }
        } else if c == ';' {
            if has_executable_sql(&current) {
                stmts.push(current.trim().to_string());
            }
            current.clear();
            i += 1;
        } else {
            current.push(c);
            i += clen;
        }
    }

    if has_executable_sql(&current) {
        stmts.push(current.trim().to_string());
    }
    stmts
}

pub fn has_executable_sql(s: &str) -> bool {
    first_sql_token(s).is_some()
}

fn first_sql_token(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut in_line_comment = false;
    let mut block_depth: usize = 0;

    while i < bytes.len() {
        let rest = &s[i..];
        let c = rest.chars().next().unwrap();
        let clen = c.len_utf8();

        if in_line_comment {
            i += clen;
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if block_depth > 0 {
            if c == '/' && bytes.get(i + 1) == Some(&b'*') {
                i += 2;
                block_depth += 1;
            } else if c == '*' && bytes.get(i + 1) == Some(&b'/') {
                i += 2;
                block_depth -= 1;
            } else {
                i += clen;
            }
            continue;
        }
        if c == '-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            in_line_comment = true;
            continue;
        }
        if c == '/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            block_depth = 1;
            continue;
        }
        if c.is_whitespace() {
            i += clen;
            continue;
        }

        let start = i;
        while i < bytes.len() {
            let ch = s[i..].chars().next().unwrap();
            if ch.is_ascii_alphanumeric() || ch == '_' {
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        if i > start {
            return Some(&s[start..i]);
        }
        return Some(&s[start..start + clen]);
    }
    None
}

pub fn first_sql_keyword(sql: &str) -> Option<String> {
    first_sql_token(sql).map(|t| t.to_ascii_uppercase())
}

pub fn can_wrap_as_subquery(sql: &str) -> bool {
    matches!(
        first_sql_keyword(sql).as_deref(),
        Some("SELECT" | "WITH" | "FROM" | "VALUES" | "TABLE" | "PIVOT" | "UNPIVOT" | "(")
    )
}

pub fn wrap_for_copy(target_sql: &str) -> Result<String, String> {
    let trimmed = target_sql.trim().trim_end_matches(';').trim();
    let Some(kw) = first_sql_keyword(trimmed) else {
        return Err("ไม่พบคำสั่ง SQL ที่สามารถ Export ได้".to_string());
    };

    const NON_COPY_KEYWORDS: &[&str] = &[
        "CREATE",
        "DROP",
        "ALTER",
        "INSERT",
        "UPDATE",
        "DELETE",
        "ATTACH",
        "DETACH",
        "PRAGMA",
        "SET",
        "RESET",
        "LOAD",
        "INSTALL",
        "CHECKPOINT",
        "COPY",
        "CALL",
        "VACUUM",
        "USE",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "EXPLAIN",
        "EXPORT",
        "IMPORT",
    ];

    if NON_COPY_KEYWORDS.contains(&kw.as_str()) {
        return Err(format!(
            "คำสั่งสุดท้าย ({kw}) ไม่สามารถ Export ด้วย COPY ได้ กรุณาเลือกคำสั่ง SELECT หรือคำสั่งที่คืนผลลัพธ์เป็นตาราง"
        ));
    }

    // ใส่ขึ้นบรรทัดใหม่ก่อนวงเล็บปิดเสมอ เพื่อไม่ให้ `-- comment` ท้ายบรรทัดกลืนวงเล็บปิด
    Ok(format!("(\n{trimmed}\n)"))
}

pub fn is_ddl_statement(sql: &str) -> bool {
    matches!(
        first_sql_keyword(sql).as_deref(),
        Some(
            "CREATE" | "DROP" | "ALTER" | "ATTACH" | "DETACH" | "USE" | "SET" | "LOAD" | "INSTALL"
        )
    )
}

fn is_valid_ident_char(c: char) -> bool {
    c.is_alphanumeric()
        || c == '_'
        || ('\u{0E01}'..='\u{0E3A}').contains(&c)
        || ('\u{0E40}'..='\u{0E5B}').contains(&c)
}

pub fn sanitize_identifier(raw: &str) -> String {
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

pub fn sanitize_view_name(file_path: &str) -> String {
    let trimmed = file_path.trim_end_matches(['/', '\\']);
    let stem = Path::new(trimmed)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("dataset");
    sanitize_identifier(stem)
}

pub fn build_preview_sql_for_object(conn: &Connection, name: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_handles_quotes_comments_and_dollar_quotes() {
        let sql = r#"
            -- leading comment; not a split
            SELECT 'a;b''c' AS s, "col;1""x" FROM t;
            /* outer /* nested ; comment */ still comment ; */
            SELECT $$hello;world$$, $tag$foo;bar$tag$;
            ; -- trailing empty
        "#;
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("'a;b''c'"));
        assert!(stmts[1].contains("$$hello;world$$"));
        assert!(stmts[1].contains("$tag$foo;bar$tag$"));
    }

    #[test]
    fn has_executable_sql_rejects_comments_only() {
        assert!(!has_executable_sql("   \n\t  "));
        assert!(!has_executable_sql(
            "-- just comment\n/* block /* nested */ */"
        ));
        assert!(has_executable_sql("-- comment\nSELECT 1"));
    }

    #[test]
    fn wrap_for_copy_handles_trailing_comment_and_rejects_ddl() {
        let wrapped = wrap_for_copy("SELECT 1 AS a -- trailing comment").unwrap();
        assert_eq!(wrapped, "(\nSELECT 1 AS a -- trailing comment\n)");

        let wrapped2 = wrap_for_copy("SELECT 1;").unwrap();
        assert_eq!(wrapped2, "(\nSELECT 1\n)");

        assert!(wrap_for_copy("CREATE VIEW v AS SELECT 1").is_err());
        assert!(wrap_for_copy("DROP TABLE t").is_err());
        assert!(wrap_for_copy("-- only comment").is_err());
    }

    #[test]
    fn sanitize_identifier_and_view_name() {
        assert_eq!(sanitize_identifier("ฟาร์มโคนม 2569"), "ฟาร์มโคนม_2569");
        assert_eq!(sanitize_identifier("2026_sales"), "v_2026_sales");
        assert_eq!(sanitize_identifier("   !!!   "), "dataset");
        assert_eq!(sanitize_identifier("a---b___c"), "a_b_c");
        assert_eq!(
            sanitize_view_name("C:/data/รายงาน-สัตว์(2026).csv"),
            "รายงาน_สัตว์_2026"
        );
    }
}
