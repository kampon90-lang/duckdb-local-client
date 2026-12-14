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

#[cfg(target_os = "macos")]
fn run_osascript_lines(script: &str) -> Vec<String> {
    let Ok(out) = std::process::Command::new("osascript")
        .arg("-e")
        .arg(script)
        .output()
    else {
        return vec![];
    };
    if !out.status.success() {
        return vec![];
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(ToString::to_string)
        .collect()
}

#[cfg(target_os = "macos")]
fn run_osascript_single(script: &str, trim_trailing_slash: bool) -> Option<String> {
    let out = std::process::Command::new("osascript")
        .arg("-e")
        .arg(script)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let trimmed = raw.trim();
    let p = if trim_trailing_slash {
        trimmed.trim_end_matches('/')
    } else {
        trimmed
    };
    if p.is_empty() {
        None
    } else {
        Some(p.to_string())
    }
}

#[cfg(not(target_os = "macos"))]
fn with_rfd_dialog<R>(
    filters: &[(&str, &[&str])],
    default_name: Option<&str>,
    action: impl FnOnce(rfd::FileDialog) -> R,
) -> R {
    #[cfg(target_os = "windows")]
    let _owner = win_topmost::TopmostOwner::new();

    let mut dialog = rfd::FileDialog::new();
    if let Some(name) = default_name {
        dialog = dialog.set_file_name(name);
    }
    for (label, exts) in filters {
        dialog = dialog.add_filter(*label, exts);
    }

    #[cfg(target_os = "windows")]
    if let Some(ref owner) = _owner {
        dialog = dialog.set_parent(owner);
    }

    action(dialog)
}

#[cfg(not(target_os = "macos"))]
fn normalize_paths(paths: Option<Vec<std::path::PathBuf>>) -> Vec<String> {
    paths
        .unwrap_or_default()
        .into_iter()
        .map(|p| p.to_string_lossy().replace('\\', "/"))
        .collect()
}

#[cfg(not(target_os = "macos"))]
fn normalize_path(path: Option<std::path::PathBuf>) -> Option<String> {
    path.map(|p| p.to_string_lossy().replace('\\', "/"))
}

pub fn pick_csv_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_lines(
            r#"
            set theFiles to choose file of type {"public.comma-separated-values-text", "csv", "parquet", "json"} with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
            "#,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_paths(with_rfd_dialog(
            &[("Data Files", &["csv", "tsv", "parquet", "json", "ndjson"])],
            None,
            |d| d.pick_files(),
        ))
    }
}

pub fn pick_data_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_lines(
            r#"
            set theFiles to choose file with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
            "#,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_paths(with_rfd_dialog(
            &[
                (
                    "All Supported Data / Excel / GIS",
                    &[
                        "csv", "tsv", "parquet", "json", "ndjson", "xlsx", "xls", "xlsb", "ods",
                        "shp", "geojson", "gpkg", "kml", "kmz", "fgb",
                    ],
                ),
                (
                    "CSV / Parquet / JSON",
                    &["csv", "tsv", "parquet", "json", "ndjson"],
                ),
                ("Excel Files", &["xlsx", "xls", "xlsb", "ods"]),
                (
                    "GIS Vector Files",
                    &["shp", "geojson", "gpkg", "kml", "kmz", "fgb", "gml", "tab"],
                ),
            ],
            None,
            |d| d.pick_files(),
        ))
    }
}

pub fn pick_gis_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_lines(
            r#"
            set theFiles to choose file with prompt "เลือกไฟล์ GIS (.shp, .geojson, .gpkg, .kml)" with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
            "#,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_paths(with_rfd_dialog(
            &[
                (
                    "GIS Vector Files",
                    &["shp", "geojson", "gpkg", "kml", "kmz", "fgb", "gml", "tab"],
                ),
                ("ESRI Shapefile", &["shp"]),
                ("GeoJSON / KML", &["geojson", "kml", "kmz"]),
                ("GeoPackage", &["gpkg"]),
            ],
            None,
            |d| d.pick_files(),
        ))
    }
}

pub fn pick_excel_files_native() -> Vec<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_lines(
            r#"
            set theFiles to choose file of type {"org.openxmlformats.spreadsheetml.sheet", "com.microsoft.excel.xls", "xlsx", "xls", "xlsb", "ods"} with multiple selections allowed
            set out to ""
            repeat with f in theFiles
                set out to out & POSIX path of f & linefeed
            end repeat
            return out
            "#,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_paths(with_rfd_dialog(
            &[("Excel Files", &["xlsx", "xls", "xlsb", "ods"])],
            None,
            |d| d.pick_files(),
        ))
    }
}

pub fn pick_folder_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose folder with prompt "เลือกโฟลเดอร์ที่เก็บไฟล์ CSV / Parquet / JSON")"#,
            true,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(&[], None, |d| d.pick_folder()))
    }
}

pub fn pick_save_path_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file name with prompt "Export (.csv, .xlsx, .parquet, .geojson, .kml, .gpkg, .shp)" default name "export.csv")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[
                ("CSV File", &["csv"]),
                ("Excel Workbook (.xlsx)", &["xlsx"]),
                ("Parquet File (ZSTD)", &["parquet"]),
                ("KML File (Google My Maps)", &["kml"]),
                ("GeoJSON File", &["geojson"]),
                ("GeoPackage", &["gpkg"]),
                ("ESRI Shapefile", &["shp"]),
            ],
            Some("export.csv"),
            |d| d.save_file(),
        ))
    }
}

pub fn pick_db_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file with prompt "เปิดไฟล์ DuckDB Database (.duckdb)")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("DuckDB Database", &["duckdb", "db"])],
            None,
            |d| d.pick_file(),
        ))
    }
}

pub fn pick_save_db_path_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file name with prompt "บันทึก DuckDB Database (.duckdb)" default name "workspace.duckdb")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("DuckDB Database", &["duckdb", "db"])],
            Some("workspace.duckdb"),
            |d| d.save_file(),
        ))
    }
}

pub fn pick_sql_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file of type {"sql", "public.plain-text", "txt"} with prompt "เปิดไฟล์ SQL")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("SQL Files", &["sql", "txt"])],
            None,
            |d| d.pick_file(),
        ))
    }
}

pub fn pick_save_sql_path_native(default_name: &str) -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let escaped = default_name.replace('"', "\\\"");
        let script = format!(
            r#"POSIX path of (choose file name with prompt "บันทึกไฟล์ SQL (.sql)" default name "{escaped}")"#
        );
        run_osascript_single(&script, false)
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("SQL File", &["sql"])],
            Some(default_name),
            |d| d.save_file(),
        ))
    }
}

pub fn pick_attach_db_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file with prompt "Attach ฐานข้อมูล (.duckdb, .sqlite, .db)")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[
                (
                    "DuckDB / SQLite Database",
                    &["duckdb", "db", "sqlite", "sqlite3"],
                ),
                ("SQLite Database", &["sqlite", "sqlite3", "db"]),
                ("DuckDB Database", &["duckdb", "db"]),
            ],
            None,
            |d| d.pick_file(),
        ))
    }
}

pub fn pick_single_csv_file_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file of type {"public.comma-separated-values-text", "csv", "tsv", "txt"} with prompt "เลือกไฟล์ CSV / TSV สำหรับพรีวิว")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("CSV / TSV Files", &["csv", "tsv", "txt"])],
            None,
            |d| d.pick_file(),
        ))
    }
}

pub fn pick_save_xlsx_path_native() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        run_osascript_single(
            r#"POSIX path of (choose file name with prompt "บันทึกไฟล์ Excel หลายชีต (.xlsx)" default name "report.xlsx")"#,
            false,
        )
    }

    #[cfg(not(target_os = "macos"))]
    {
        normalize_path(with_rfd_dialog(
            &[("Excel Workbook (.xlsx)", &["xlsx"])],
            Some("report.xlsx"),
            |d| d.save_file(),
        ))
    }
}
