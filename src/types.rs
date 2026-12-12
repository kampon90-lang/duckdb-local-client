use serde::{Deserialize, Serialize};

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
}

#[derive(Deserialize)]
pub struct CountRowsRequest {
    pub sql: String,
}

#[derive(Serialize)]
pub struct CountRowsResponse {
    pub total_row_count: i64,
    pub elapsed_ms: u128,
}

#[derive(Deserialize)]
pub struct ValidateRequest {
    pub sql: String,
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
    pub name: String,
    pub kind: String,
    pub columns: Vec<SchemaColumn>,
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
