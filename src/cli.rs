use duckdb::Connection;
use std::{collections::BTreeMap, sync::Mutex, time::Instant};

use crate::{
    db::{execute_duckdb, init_connection},
    sql::substitute_sql_params,
    state::ResourceConfig,
    types::QueryResponse,
};

pub enum CliAction {
    StartServer,
    Exit(i32),
}

#[derive(Debug, PartialEq, Eq)]
struct CliRunConfig {
    sql_file: String,
    db_path: Option<String>,
    vars: BTreeMap<String, String>,
    format: String,
    max_rows: usize,
}

#[derive(Debug, PartialEq, Eq)]
enum ParsedCli {
    StartServer,
    ShowHelp,
    ShowVersion,
    Run(CliRunConfig),
}

fn parse_cli_args(args: &[String]) -> Result<ParsedCli, String> {
    if args.is_empty() {
        return Ok(ParsedCli::StartServer);
    }

    let mut sql_file: Option<String> = None;
    let mut db_path: Option<String> = None;
    let mut vars: BTreeMap<String, String> = BTreeMap::new();
    let mut format = "table".to_string();
    let mut max_rows: usize = 1000;

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(ParsedCli::ShowHelp),
            "-V" | "--version" => return Ok(ParsedCli::ShowVersion),
            "--run" | "-f" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("กรุณาระบุพาธไฟล์ .sql หลัง --run".into());
                };
                sql_file = Some(val.clone());
            }
            "--db" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("กรุณาระบุพาธไฟล์ .duckdb หลัง --db".into());
                };
                db_path = Some(val.clone());
            }
            "--var" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("กรุณาระบุค่า key=value หลัง --var".into());
                };
                let Some((k, v)) = val.split_once('=') else {
                    return Err(format!("รูปแบบ --var ไม่ถูกต้อง (ต้องเป็น key=value): {val}"));
                };
                vars.insert(k.trim().to_string(), v.to_string());
            }
            "--format" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("กรุณาระบุรูปแบบหลัง --format (table|csv|json|none)".into());
                };
                let lower = val.to_lowercase();
                if !matches!(lower.as_str(), "table" | "csv" | "json" | "none") {
                    return Err(format!(
                        "รูปแบบ --format ไม่รองรับ: {val} (รองรับ table, csv, json, none)"
                    ));
                }
                format = lower;
            }
            "--max-rows" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("กรุณาระบุจำนวนแถวหลัง --max-rows".into());
                };
                max_rows = val
                    .parse::<usize>()
                    .map_err(|_| format!("ค่า --max-rows ไม่ถูกต้อง: {val}"))?
                    .clamp(1, 1_000_000);
            }
            other => {
                return Err(format!("ไม่รู้จักอาร์กิวเมนต์: {other} (ใช้ --help เพื่อดูวิธีใช้งาน)"));
            }
        }
        i += 1;
    }

    match sql_file {
        Some(file) => Ok(ParsedCli::Run(CliRunConfig {
            sql_file: file,
            db_path,
            vars,
            format,
            max_rows,
        })),
        None => Err("กรุณาระบุ --run <pipeline.sql> เพื่อรันโหมด CLI หรือไม่ใส่ flag เพื่อเปิด UI".into()),
    }
}

fn print_help() {
    println!(
        "duck_ui {} — Local-first DuckDB SQL & ETL Workbench\n\n\
การใช้งาน (Usage):\n\
  duck_ui                              เปิดเซิร์ฟเวอร์และหน้าเว็บ UI บนเครื่อง\n\
  duck_ui --run <file.sql> [options]   รันไฟล์ SQL แบบ Headless CLI (ไม่ต้องเปิดเบราว์เซอร์)\n\n\
ตัวเลือกโหมด CLI (Options):\n\
  --run, -f <file.sql>       ไฟล์ SQL ที่ต้องการรัน (รองรับหลายคำสั่งและ {{{{var}}}})\n\
  --db <workspace.duckdb>    เปิดฐานข้อมูล .duckdb (หากไม่ระบุจะใช้ :memory:)\n\
  --var <key=value>          กำหนดค่าตัวแปร {{{{key}}}} ใน SQL (ระบุซ้ำได้หลายตัว)\n\
  --format <fmt>             รูปแบบผลลัพธ์: table (ค่าเริ่มต้น), csv, json, none\n\
  --max-rows <N>             จำนวนแถวสูงสุดที่แสดงผลทาง stdout (ค่าเริ่มต้น 1000)\n\
  -h, --help                 แสดงวิธีใช้งาน\n\
  -V, --version              แสดงเวอร์ชัน\n",
        env!("CARGO_PKG_VERSION")
    );
}

fn csv_escape_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn print_query_output(resp: &QueryResponse, format: &str) {
    if format == "none" || resp.columns.is_empty() {
        return;
    }

    match format {
        "json" => {
            let records: Vec<serde_json::Map<String, serde_json::Value>> = resp
                .rows
                .iter()
                .map(|row| {
                    let mut map = serde_json::Map::new();
                    for (idx, col) in resp.columns.iter().enumerate() {
                        let val = match row.get(idx).and_then(|v| v.as_deref()) {
                            Some(s) => serde_json::Value::String(s.to_string()),
                            None => serde_json::Value::Null,
                        };
                        map.insert(col.clone(), val);
                    }
                    map
                })
                .collect();
            if let Ok(text) = serde_json::to_string_pretty(&records) {
                println!("{text}");
            }
        }
        "csv" => {
            let header = resp
                .columns
                .iter()
                .map(|c| csv_escape_field(c))
                .collect::<Vec<_>>()
                .join(",");
            println!("{header}");
            for row in &resp.rows {
                let line = row
                    .iter()
                    .map(|cell| match cell {
                        Some(s) => csv_escape_field(s),
                        None => String::new(),
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                println!("{line}");
            }
        }
        _ => {
            let mut widths: Vec<usize> = resp
                .columns
                .iter()
                .map(|c| c.chars().count().min(48))
                .collect();
            for row in &resp.rows {
                for (i, cell) in row.iter().enumerate() {
                    if let Some(w) = widths.get_mut(i) {
                        let len = cell.as_deref().unwrap_or("NULL").chars().count().min(48);
                        if len > *w {
                            *w = len;
                        }
                    }
                }
            }
            let fmt_row = |vals: &[String]| -> String {
                vals.iter()
                    .enumerate()
                    .map(|(i, v)| {
                        let w = widths.get(i).copied().unwrap_or(8);
                        let clipped: String = if v.chars().count() > 48 {
                            let mut s: String = v.chars().take(47).collect();
                            s.push('…');
                            s
                        } else {
                            v.clone()
                        };
                        format!("{clipped:w$}")
                    })
                    .collect::<Vec<_>>()
                    .join(" | ")
            };
            println!("{}", fmt_row(&resp.columns));
            let sep = widths
                .iter()
                .map(|w| "-".repeat(*w))
                .collect::<Vec<_>>()
                .join("-+-");
            println!("{sep}");
            for row in &resp.rows {
                let vals: Vec<String> = row
                    .iter()
                    .map(|c| c.clone().unwrap_or_else(|| "NULL".to_string()))
                    .collect();
                println!("{}", fmt_row(&vals));
            }
        }
    }
}

fn execute_cli_run(cfg: CliRunConfig) -> Result<(), String> {
    let raw = std::fs::read_to_string(&cfg.sql_file)
        .map_err(|e| format!("ไม่สามารถอ่านไฟล์ SQL ({}): {e}", cfg.sql_file))?;
    let clean = raw.strip_prefix('\u{FEFF}').unwrap_or(&raw);
    let resolved_sql = substitute_sql_params(clean, &cfg.vars)?;

    let resource_cfg = Mutex::new(ResourceConfig::default());
    let conn = match &cfg.db_path {
        Some(p) => Connection::open(p).map_err(|e| format!("ไม่สามารถเปิดฐานข้อมูล ({p}): {e}"))?,
        None => Connection::open_in_memory()
            .map_err(|e| format!("ไม่สามารถเปิด DuckDB In-memory ได้: {e}"))?,
    };
    init_connection(&conn, &resource_cfg);
    let conn_mutex = Mutex::new(conn);

    let start = Instant::now();
    let resp = execute_duckdb(&conn_mutex, &resolved_sql, cfg.max_rows, None)?;

    for entry in &resp.step_logs {
        eprintln!(
            "[step {}/{}] {} ({} ms) {}",
            entry.step,
            resp.statements_executed,
            entry.status.to_uppercase(),
            entry.elapsed_ms,
            entry.sql_preview
        );
    }

    print_query_output(&resp, &cfg.format);

    eprintln!(
        "Done: {} statement(s), {} row(s) shown{} in {} ms",
        resp.statements_executed,
        resp.row_count,
        if resp.truncated { " (truncated)" } else { "" },
        start.elapsed().as_millis()
    );
    Ok(())
}

pub fn try_run_cli() -> CliAction {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_cli_args(&args) {
        Ok(ParsedCli::StartServer) => CliAction::StartServer,
        Ok(ParsedCli::ShowHelp) => {
            print_help();
            CliAction::Exit(0)
        }
        Ok(ParsedCli::ShowVersion) => {
            println!("duck_ui {}", env!("CARGO_PKG_VERSION"));
            CliAction::Exit(0)
        }
        Ok(ParsedCli::Run(cfg)) => match execute_cli_run(cfg) {
            Ok(()) => CliAction::Exit(0),
            Err(e) => {
                eprintln!("Error: {e}");
                CliAction::Exit(1)
            }
        },
        Err(e) => {
            eprintln!("Error: {e}");
            CliAction::Exit(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_cli_args_handles_run_vars_and_flags() {
        let empty: Vec<String> = vec![];
        assert_eq!(parse_cli_args(&empty).unwrap(), ParsedCli::StartServer);

        let help = vec!["--help".to_string()];
        assert_eq!(parse_cli_args(&help).unwrap(), ParsedCli::ShowHelp);

        let run_args: Vec<String> = [
            "--run",
            "etl.sql",
            "--db",
            "work.duckdb",
            "--var",
            "month=2026-12",
            "--var",
            "limit=50",
            "--format",
            "csv",
            "--max-rows",
            "500",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        let parsed = parse_cli_args(&run_args).unwrap();
        let mut expected_vars = BTreeMap::new();
        expected_vars.insert("month".into(), "2026-12".into());
        expected_vars.insert("limit".into(), "50".into());

        assert_eq!(
            parsed,
            ParsedCli::Run(CliRunConfig {
                sql_file: "etl.sql".into(),
                db_path: Some("work.duckdb".into()),
                vars: expected_vars,
                format: "csv".into(),
                max_rows: 500,
            })
        );
    }
}
