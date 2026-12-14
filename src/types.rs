use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

fn default_max_rows() -> usize {
    1000
}

fn default_true() -> bool {
    true
}

fn default_snippet_category() -> String {
    "custom".to_string()
}

#[derive(Deserialize)]
pub struct QueryRequest {
    pub sql: String,
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Deserialize)]
pub struct CountRowsRequest {
    pub sql: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct CountRowsResponse {
    pub total_row_count: i64,
    pub elapsed_ms: u128,
}

#[derive(Deserialize)]
pub struct ValidateRequest {
    pub sql: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct ValidateResponse {
    pub status: &'static str,
    pub message: String,
}

#[derive(Deserialize)]
pub struct ExportRequest {
    pub sql: String,
    #[serde(default = "default_true")]
    pub csv_bom: bool,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Clone, Serialize)]
pub struct StepLogEntry {
    pub step: usize,
    pub sql_preview: String,
    pub status: String,
    pub elapsed_ms: u128,
    pub row_count: Option<usize>,
    pub error: Option<String>,
}

#[derive(Serialize)]
pub struct QueryResponse {
    pub columns: Vec<String>,
    pub column_types: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub row_count: usize,
    pub total_row_count: Option<usize>,
    pub col_count: usize,
    pub truncated: bool,
    pub statements_executed: usize,
    pub elapsed_ms: u128,
    pub step_logs: Vec<StepLogEntry>,
}

#[derive(Serialize)]
pub struct ExportResponse {
    pub cancelled: bool,
    pub path: Option<String>,
    pub format_label: String,
    pub elapsed_ms: u128,
}

#[derive(Serialize)]
pub struct SchemaColumn {
    pub name: String,
    pub data_type: String,
}

#[derive(Serialize)]
pub struct SchemaObject {
    pub database: String,
    pub name: String,
    pub kind: String,
    pub columns: Vec<SchemaColumn>,
}

#[derive(Serialize)]
pub struct AttachedDbInfo {
    pub name: String,
    pub path: Option<String>,
    pub read_only: bool,
    pub db_type: String,
}

#[derive(Serialize)]
pub struct SchemaResponse {
    pub threads: String,
    pub db_label: String,
    pub db_path: Option<String>,
    pub spatial_loaded: bool,
    pub spatial_path: Option<String>,
    pub using_fallback_port: bool,
    pub port: u16,
    pub shutdown_grace_secs: u64,
    pub attached_dbs: Vec<AttachedDbInfo>,
    pub objects: Vec<SchemaObject>,
}

#[derive(Serialize)]
pub struct SpatialLoadResponse {
    pub loaded: bool,
    pub message: String,
    pub install_path: Option<String>,
}

#[derive(Serialize)]
pub struct DbActionResponse {
    pub cancelled: bool,
    pub db_label: String,
    pub db_path: Option<String>,
    pub message: String,
}

#[derive(Deserialize, Default)]
pub struct AttachDbRequest {
    #[serde(default = "default_true")]
    pub read_only: bool,
    #[serde(default)]
    pub alias: Option<String>,
}

#[derive(Serialize)]
pub struct AttachDbResponse {
    pub cancelled: bool,
    pub alias: Option<String>,
    pub path: Option<String>,
    pub db_type: Option<String>,
    pub message: String,
}

#[derive(Deserialize)]
pub struct DetachDbRequest {
    pub alias: String,
}

#[derive(Serialize)]
pub struct DetachDbResponse {
    pub detached: String,
}

#[derive(Serialize)]
pub struct ErrorResponse {
    pub error: String,
}

#[derive(Serialize)]
pub struct PickFilesResponse {
    pub paths: Vec<String>,
    pub suggested_sql: Option<String>,
}

#[derive(Serialize)]
pub struct CreateViewsResponse {
    pub created: Vec<String>,
    pub suggested_sql: Option<String>,
    pub detail: Option<String>,
}

#[derive(Deserialize)]
pub struct DropObjectRequest {
    pub name: String,
    pub kind: String,
}

#[derive(Serialize)]
pub struct DropResponse {
    pub dropped: usize,
}

#[derive(Serialize)]
pub struct OpenSqlResponse {
    pub cancelled: bool,
    pub path: Option<String>,
    pub filename: Option<String>,
    pub content: Option<String>,
}

#[derive(Deserialize)]
pub struct SaveSqlRequest {
    pub content: String,
    pub suggested_name: Option<String>,
}

#[derive(Serialize)]
pub struct SaveSqlResponse {
    pub cancelled: bool,
    pub path: Option<String>,
    pub filename: Option<String>,
}

#[derive(Deserialize, Default)]
pub struct GisImportRequest {
    #[serde(default)]
    pub encoding: Option<String>,
}

#[derive(Deserialize)]
pub struct ViewSqlRequest {
    pub name: String,
}

#[derive(Serialize)]
pub struct ViewSqlResponse {
    pub name: String,
    pub sql: String,
}

#[derive(Deserialize)]
pub struct MaterializeRequest {
    pub name: String,
    #[serde(default)]
    pub target_name: Option<String>,
    #[serde(default)]
    pub drop_view: Option<bool>,
}

#[derive(Serialize)]
pub struct MaterializeResponse {
    pub table_name: String,
    pub row_count: i64,
    pub elapsed_ms: u128,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CustomSnippet {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub desc: String,
    #[serde(default = "default_snippet_category")]
    pub category: String,
    pub code: String,
}

#[derive(Serialize)]
pub struct SnippetsResponse {
    pub exists: bool,
    pub path: String,
    pub snippets: Vec<CustomSnippet>,
}

#[derive(Deserialize)]
pub struct SaveSnippetsRequest {
    pub snippets: Vec<CustomSnippet>,
}

#[derive(Serialize)]
pub struct SaveSnippetsResponse {
    pub path: String,
    pub count: usize,
}

#[derive(Serialize)]
pub struct ResourceStatusResponse {
    pub busy: bool,
    pub memory_used_bytes: i64,
    pub temp_used_bytes: i64,
    pub memory_limit: String,
    pub temp_directory: String,
    pub threads: String,
}

#[derive(Deserialize)]
pub struct ResourceConfigRequest {
    #[serde(default)]
    pub memory_limit: Option<String>,
    #[serde(default)]
    pub temp_directory: Option<String>,
    #[serde(default)]
    pub threads: Option<u32>,
}

#[derive(Serialize)]
pub struct PickDirResponse {
    pub cancelled: bool,
    pub path: Option<String>,
}

#[derive(Deserialize)]
pub struct ExplainRequest {
    pub sql: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct ExplainNode {
    pub name: String,
    pub timing_ms: f64,
    pub pct: f64,
    pub cardinality: i64,
    pub depth: usize,
    pub extra: String,
}

#[derive(Serialize)]
pub struct ExplainResponse {
    pub total_ms: f64,
    pub nodes: Vec<ExplainNode>,
    pub raw_plan: String,
    pub elapsed_ms: u128,
}

#[derive(Deserialize)]
pub struct ColumnProfileRequest {
    pub sql: String,
    pub column: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct TopValueEntry {
    pub value: String,
    pub count: i64,
    pub pct: f64,
}

#[derive(Serialize)]
pub struct ColumnProfileResponse {
    pub column: String,
    pub total_rows: i64,
    pub null_count: i64,
    pub distinct_count: i64,
    pub min_val: Option<String>,
    pub max_val: Option<String>,
    pub avg_val: Option<String>,
    pub median_val: Option<String>,
    pub top_values: Vec<TopValueEntry>,
    pub elapsed_ms: u128,
}

#[derive(Serialize)]
pub struct CsvPickResponse {
    pub cancelled: bool,
    pub path: Option<String>,
    pub suggested_view_name: Option<String>,
}

#[derive(Deserialize)]
pub struct CsvWizardRequest {
    pub path: String,
    #[serde(default)]
    pub delim: Option<String>,
    #[serde(default)]
    pub skip: usize,
    #[serde(default = "default_true")]
    pub header: bool,
    #[serde(default)]
    pub all_varchar: bool,
    #[serde(default)]
    pub ignore_errors: bool,
    #[serde(default)]
    pub encoding: Option<String>,
    #[serde(default)]
    pub view_name: Option<String>,
}

#[derive(Serialize)]
pub struct CsvPreviewResponse {
    pub columns: Vec<String>,
    pub column_types: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub generated_sql: String,
    pub view_name: String,
    pub note: Option<String>,
}

#[derive(Serialize)]
pub struct CsvCreateViewResponse {
    pub view_name: String,
    pub generated_sql: String,
    pub suggested_sql: String,
}

#[derive(Deserialize)]
pub struct MultiSheetItem {
    pub sheet_name: String,
    pub sql: String,
}

#[derive(Deserialize)]
pub struct MultiSheetExportRequest {
    pub items: Vec<MultiSheetItem>,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct MultiSheetExportResponse {
    pub cancelled: bool,
    pub path: Option<String>,
    pub sheets_written: usize,
    pub total_rows: usize,
    pub elapsed_ms: u128,
}

#[derive(Deserialize)]
pub struct TableDiffRequest {
    pub table_a: String,
    pub table_b: String,
    #[serde(default)]
    pub db_a: Option<String>,
    #[serde(default)]
    pub db_b: Option<String>,
}

#[derive(Serialize)]
pub struct SchemaDiffItem {
    pub column: String,
    pub status: String,
    pub type_a: Option<String>,
    pub type_b: Option<String>,
}

#[derive(Serialize)]
pub struct TableDiffResponse {
    pub rows_a: i64,
    pub rows_b: i64,
    pub only_in_a_count: i64,
    pub only_in_b_count: i64,
    pub common_columns: Vec<String>,
    pub schema_diff: Vec<SchemaDiffItem>,
    pub sample_columns: Vec<String>,
    pub only_in_a_sample: Vec<Vec<Option<String>>>,
    pub only_in_b_sample: Vec<Vec<Option<String>>>,
    pub diff_sql: String,
    pub elapsed_ms: u128,
}
