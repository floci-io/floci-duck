use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Deserialize)]
pub struct ExecuteRequest {
    pub sql: String,
    pub s3_endpoint: String,
    pub s3_region: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub s3_use_ssl: Option<bool>,
    pub s3_url_style: Option<String>,
    pub output_s3_path: Option<String>,
    pub setup_sql: Option<String>,
    #[allow(dead_code)]
    pub variables: Option<HashMap<String, String>>,
    /// The statement types `sql` may be, by DuckDB's names; `SELECT` alone when absent. With
    /// `output_s3_path`, `sql` is the query of a COPY and this list does not apply.
    #[serde(default = "select_only")]
    pub allowed_statement_types: Vec<String>,
    /// Path prefixes the statements may read and write besides `s3://`; none may be empty.
    #[serde(default)]
    pub allowed_prefixes: Vec<String>,
    /// View definitions run once the request is locked down, before `sql`: each entry exactly
    /// one `CREATE VIEW` or `CREATE OR REPLACE VIEW` statement, and nothing else. The reads a view
    /// binds when it is created then go through the same limits as the request's own statements,
    /// which `setup_sql`, run before the lockdown, does not.
    #[serde(default)]
    pub locked_setup_sql: Vec<String>,
}

/// Every caller that does not say otherwise may run queries only.
fn select_only() -> Vec<String> {
    vec!["SELECT".to_string()]
}

#[derive(Serialize)]
pub struct ExecuteResponse {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Request for /query — runs SQL and returns rows as JSON.
/// S3 fields mirror ExecuteRequest so callers can share the same config.
#[derive(Debug, Deserialize)]
pub struct QueryRequest {
    pub sql: String,
    pub s3_endpoint: String,
    pub s3_region: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub s3_use_ssl: Option<bool>,
    pub s3_url_style: Option<String>,
    pub setup_sql: Option<String>,
    /// When true, row values are encoded losslessly: exact decimals, ISO-8601 temporals,
    /// nested lists/structs as JSON, base64 blobs. Off by default so existing callers see
    /// unchanged output.
    #[serde(default)]
    pub typed_values: bool,
    /// Optional statement run after `sql` in the same connection; its result is returned
    /// as `followup`. Lets a caller read state a DML statement just changed.
    pub followup_sql: Option<String>,
    /// When true, the `sql` result is also returned as Arrow IPC messages in `arrow`.
    #[serde(default)]
    pub arrow_ipc: bool,
    /// The statement types `sql` and `followup_sql` may be, by DuckDB's names; `SELECT` alone
    /// when absent.
    #[serde(default = "select_only")]
    pub allowed_statement_types: Vec<String>,
    /// Path prefixes the statements may read and write besides `s3://`; none may be empty.
    #[serde(default)]
    pub allowed_prefixes: Vec<String>,
    /// View definitions run once the request is locked down, before `sql`: each entry exactly
    /// one `CREATE VIEW` or `CREATE OR REPLACE VIEW` statement, and nothing else. The reads a view
    /// binds when it is created then go through the same limits as the request's own statements,
    /// which `setup_sql`, run before the lockdown, does not.
    #[serde(default)]
    pub locked_setup_sql: Vec<String>,
}

/// A result as Arrow IPC: one encapsulated schema message and one encapsulated record batch
/// message per batch, each base64-encoded.
#[derive(Serialize)]
pub struct ArrowIpc {
    pub schema: String,
    pub batches: Vec<ArrowIpcBatch>,
}

#[derive(Serialize)]
pub struct ArrowIpcBatch {
    pub data: String,
    pub row_count: usize,
}

/// Columns and rows of one statement's result.
#[derive(Serialize)]
pub struct QueryResult {
    pub columns: Vec<Column>,
    pub rows: Vec<serde_json::Map<String, serde_json::Value>>,
}

/// A result column: its name and DuckDB SQL type, as `DESCRIBE` would print it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: String,
    /// The JSON row key when it differs from the original SQL name. Omitted for unique names
    /// and Arrow results, so existing metadata consumers still see the original names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_key: Option<String>,
}

impl Column {
    pub fn json_key(&self) -> &str {
        self.row_key.as_deref().unwrap_or(&self.name)
    }
}

#[derive(Serialize)]
pub struct QueryResponse {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<Column>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<serde_json::Map<String, serde_json::Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub followup: Option<QueryResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arrow: Option<ArrowIpc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}
