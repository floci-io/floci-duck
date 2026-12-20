//! A request's DuckDB session, driven through the C API.
//!
//! Every statement of a request runs on one connection, because the statement-type check has to
//! bind a statement against the session it then runs in: a temporary table, a temporary macro or a
//! `search_path` set up by `setup_sql` exists on that connection only. The `duckdb` crate does not
//! hand out its connection handle, so the session opens its own on the request's database.

use duckdb::arrow::array::{Array, BooleanArray, StructArray};
use duckdb::arrow::datatypes::{Schema, SchemaRef};
use duckdb::arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::core::LogicalTypeId;
use duckdb::ffi;
use std::ffi::{CStr, CString, c_char};
use std::fmt;
use std::sync::Arc;

/// A request refused before any of its SQL ran: answered with HTTP 400 rather than as a DuckDB
/// failure.
#[derive(Debug)]
pub struct Refused(pub String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

/// A connection to a request's database. It must be dropped before the database is closed.
pub struct Session {
    connection: ffi::duckdb_connection,
}

impl Session {
    /// Opens a session on `database`, which must outlive it.
    pub fn connect(database: ffi::duckdb_database) -> anyhow::Result<Session> {
        let mut connection: ffi::duckdb_connection = std::ptr::null_mut();
        // SAFETY: the caller keeps `database` open for the session's life, and duckdb_disconnect
        // accepts the null handle a failed connect leaves.
        if unsafe { ffi::duckdb_connect(database, &mut connection) } != ffi::DuckDBSuccess {
            unsafe { ffi::duckdb_disconnect(&mut connection) };
            anyhow::bail!("could not open a session on the request database");
        }
        Ok(Session { connection })
    }

    /// Runs every statement of `sql` in order, whatever its type: for SQL the caller is trusted
    /// with, never for the request's own statements.
    pub fn execute_batch(&self, sql: &str) -> anyhow::Result<()> {
        let extracted = Extracted::new(self.connection, sql)?;
        for index in 0..extracted.count {
            extracted.prepare(self.connection, index)?.execute()?;
        }
        Ok(())
    }

    /// The BOOLEAN that `sql`, one query the caller is trusted with, returns in its first row.
    pub fn query_bool(&self, sql: &str) -> anyhow::Result<bool> {
        let extracted = self.single_statement(sql)?;
        let (_, batches) = extracted.prepare(self.connection, 0)?.query_arrow()?;
        batches
            .first()
            .filter(|batch| batch.num_rows() > 0)
            .and_then(|batch| batch.column(0).as_any().downcast_ref::<BooleanArray>())
            .filter(|column| !column.is_null(0))
            .map(|column| column.value(0))
            .ok_or_else(|| anyhow::anyhow!("{sql} returned no boolean"))
    }

    /// Prepares `sql`, which must be exactly one statement whose type `allowed` names. Preparing
    /// binds the statement without running it, so a refused statement has no effect.
    pub fn prepare_allowed(&self, sql: &str, allowed: &[String]) -> anyhow::Result<Prepared> {
        let extracted = self.single_statement(sql)?;
        let statement = extracted.prepare(self.connection, 0)?;
        let kind = statement.kind(sql);
        // Refused whatever the caller allows: ATTACH would add a catalog or a database of the
        // statement's choosing (a request that needs one attaches it in setup_sql), EXECUTE runs a
        // prepared statement whose type was never checked, and EXPLAIN ANALYZE runs the statement
        // it explains.
        let kind = if kind == "EXPLAIN" && explain_runs_its_statement(sql) {
            "EXPLAIN ANALYZE"
        } else {
            kind
        };
        let never = matches!(kind, "ATTACH" | "EXECUTE" | "EXPLAIN ANALYZE");
        if never || !allowed.iter().any(|name| name.eq_ignore_ascii_case(kind)) {
            return Err(
                Refused(format!("{kind} statements are not allowed in this request")).into(),
            );
        }
        // CREATE SECRET is a CREATE statement too, and a secret would send s3:// reads and writes
        // to an endpoint of the statement's choosing. Every CREATE of a catalog object (table,
        // view, macro, schema, type, sequence, index) reports a single BIGINT "Count" column, and
        // a secret reports "Success": a CREATE with any other result is refused.
        if kind == "CREATE" && !statement.reports_count() {
            return Err(Refused(
                "CREATE SECRET statements are not allowed in this request".to_string(),
            )
            .into());
        }
        Ok(statement)
    }

    /// Prepares `sql`, which must be exactly one `CREATE VIEW` or `CREATE OR REPLACE VIEW`
    /// statement ([`defines_view`]): what a request's `locked_setup_sql` may hold. The bound
    /// statement must also be a CREATE reporting a count, as [`Session::prepare_allowed`] checks,
    /// so neither a secret, an attached database, a write nor a setting passes as one.
    pub fn prepare_view(&self, sql: &str) -> anyhow::Result<Prepared> {
        if !defines_view(sql) {
            return Err(Refused(LOCKED_SETUP_ONLY_VIEWS.to_string()).into());
        }
        self.prepare_allowed(sql, &["CREATE".to_string()])
    }

    /// Parses `sql` and refuses it unless it holds exactly one statement.
    pub fn single_statement(&self, sql: &str) -> anyhow::Result<Extracted> {
        let extracted = Extracted::new(self.connection, sql)?;
        if extracted.count != 1 {
            return Err(Refused(format!(
                "expected exactly one SQL statement, got {}",
                extracted.count
            ))
            .into());
        }
        Ok(extracted)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // SAFETY: the connection came from duckdb_connect and is disconnected once, here.
        unsafe { ffi::duckdb_disconnect(&mut self.connection) };
    }
}

/// The statements DuckDB parsed out of a SQL text.
pub struct Extracted {
    handle: ffi::duckdb_extracted_statements,
    count: u64,
}

impl Extracted {
    fn new(connection: ffi::duckdb_connection, sql: &str) -> anyhow::Result<Extracted> {
        let text = CString::new(sql)?;
        let mut handle: ffi::duckdb_extracted_statements = std::ptr::null_mut();
        // SAFETY: `connection` belongs to a live session and `text` is NUL-terminated and outlives the call.
        let count =
            unsafe { ffi::duckdb_extract_statements(connection, text.as_ptr(), &mut handle) };
        let extracted = Extracted { handle, count };
        if count == 0 {
            // SAFETY: `handle` was just set by duckdb_extract_statements and is owned by `extracted`.
            let error = text_of(unsafe { ffi::duckdb_extract_statements_error(handle) });
            if !error.is_empty() {
                anyhow::bail!(error);
            }
        }
        Ok(extracted)
    }

    fn prepare(&self, connection: ffi::duckdb_connection, index: u64) -> anyhow::Result<Prepared> {
        let mut statement: ffi::duckdb_prepared_statement = std::ptr::null_mut();
        // SAFETY: `self.handle` holds statements extracted on `connection`, and callers pass an index
        // below `self.count`.
        let state = unsafe {
            ffi::duckdb_prepare_extracted_statement(connection, self.handle, index, &mut statement)
        };
        // Owned before the state is looked at: a failed prepare still has to be destroyed.
        let prepared = Prepared { statement };
        if state != ffi::DuckDBSuccess {
            // SAFETY: `prepared` owns the statement the call above set; text_of copies the error.
            anyhow::bail!(text_of(unsafe {
                ffi::duckdb_prepare_error(prepared.statement)
            }));
        }
        Ok(prepared)
    }
}

impl Drop for Extracted {
    fn drop(&mut self) {
        // SAFETY: the handle came from duckdb_extract_statements and is destroyed once, here.
        unsafe { ffi::duckdb_destroy_extracted(&mut self.handle) };
    }
}

/// A bound statement, ready to run.
pub struct Prepared {
    statement: ffi::duckdb_prepared_statement,
}

impl Prepared {
    /// DuckDB's name for the statement's type, as `allowed_statement_types` lists it.
    fn kind(&self, sql: &str) -> &'static str {
        // SAFETY: `self.statement` is a prepared statement this value owns until it drops.
        let kind =
            statement_type_name(unsafe { ffi::duckdb_prepared_statement_type(self.statement) });
        // The C API has no constant for MERGE INTO and reports it as INVALID, as it does
        // UPDATE EXTENSIONS (COPY FROM DATABASE always parses into several statements). Only
        // MERGE INTO starts with MERGE.
        if kind == "INVALID" && first_keyword(sql).eq_ignore_ascii_case("MERGE") {
            return "MERGE_INTO";
        }
        kind
    }

    /// Whether the result is the single BIGINT `Count` column of a statement that changes rows or
    /// adds a catalog object.
    fn reports_count(&self) -> bool {
        // SAFETY: `self.statement` is live; the column name DuckDB allocates is copied, then freed once.
        unsafe {
            if ffi::duckdb_prepared_statement_column_count(self.statement) != 1 {
                return false;
            }
            let name = ffi::duckdb_prepared_statement_column_name(self.statement, 0);
            if name.is_null() {
                return false;
            }
            let is_count = CStr::from_ptr(name).to_bytes() == b"Count";
            ffi::duckdb_free(name as *mut std::ffi::c_void);
            is_count && matches!(self.column_type_id(0), LogicalTypeId::Bigint)
        }
    }

    /// The DuckDB type of result column `index`.
    pub fn column_type_id(&self, index: usize) -> LogicalTypeId {
        // SAFETY: `self.statement` is live; the logical type is checked for null and destroyed once.
        unsafe {
            let mut logical =
                ffi::duckdb_prepared_statement_column_logical_type(self.statement, index as u64);
            if logical.is_null() {
                return LogicalTypeId::Invalid;
            }
            let id = ffi::duckdb_get_type_id(logical);
            ffi::duckdb_destroy_logical_type(&mut logical);
            LogicalTypeId::from(id)
        }
    }

    /// Runs the statement and drops its result.
    pub fn execute(&self) -> anyhow::Result<()> {
        // SAFETY: duckdb_execute_prepared fills the zeroed result, which is destroyed once after its
        // error is copied.
        unsafe {
            let mut result: ffi::duckdb_result = std::mem::zeroed();
            let state = ffi::duckdb_execute_prepared(self.statement, &mut result);
            let error = if state == ffi::DuckDBSuccess {
                None
            } else {
                Some(text_of(ffi::duckdb_result_error(&mut result)))
            };
            ffi::duckdb_destroy_result(&mut result);
            match error {
                Some(error) => anyhow::bail!(error),
                None => Ok(()),
            }
        }
    }

    /// Runs the statement and returns its result as Arrow record batches.
    pub fn query_arrow(&self) -> anyhow::Result<(SchemaRef, Vec<RecordBatch>)> {
        let mut result = ArrowResult(std::ptr::null_mut());
        // SAFETY: `result` owns the Arrow result and destroys it on drop; the schema and array
        // pointers point at locals that outlive each call, and each array is moved into from_ffi once.
        unsafe {
            if ffi::duckdb_execute_prepared_arrow(self.statement, &mut result.0)
                != ffi::DuckDBSuccess
            {
                anyhow::bail!(result.error());
            }
            let mut schema = FFI_ArrowSchema::empty();
            let mut schema_out: *mut FFI_ArrowSchema = &mut schema;
            if ffi::duckdb_query_arrow_schema(
                result.0,
                &mut schema_out as *mut *mut FFI_ArrowSchema as *mut ffi::duckdb_arrow_schema,
            ) != ffi::DuckDBSuccess
            {
                anyhow::bail!(result.error());
            }
            let arrow_schema: SchemaRef = Arc::new(Schema::try_from(&schema)?);
            let mut batches = Vec::new();
            loop {
                let mut array = FFI_ArrowArray::empty();
                let mut array_out: *mut FFI_ArrowArray = &mut array;
                if ffi::duckdb_query_arrow_array(
                    result.0,
                    &mut array_out as *mut *mut FFI_ArrowArray as *mut ffi::duckdb_arrow_array,
                ) != ffi::DuckDBSuccess
                {
                    anyhow::bail!(result.error());
                }
                if array.is_empty() {
                    break;
                }
                let data = from_ffi(array, &schema)?;
                batches.push(RecordBatch::from(StructArray::from(data)));
            }
            Ok((arrow_schema, batches))
        }
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        // SAFETY: the statement came from duckdb_prepare_extracted_statement and is destroyed once, here.
        unsafe { ffi::duckdb_destroy_prepare(&mut self.statement) };
    }
}

/// A materialized result of the C API's Arrow interface.
struct ArrowResult(ffi::duckdb_arrow);

impl ArrowResult {
    fn error(&self) -> String {
        // The C API leaves the result unset when the statement could not start, and reads
        // through it without a null check.
        if self.0.is_null() {
            return "the statement could not be run".to_string();
        }
        // SAFETY: `self.0` is not null, so it is the live result duckdb_execute_prepared_arrow set.
        text_of(unsafe { ffi::duckdb_query_arrow_error(self.0) })
    }
}

impl Drop for ArrowResult {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: a non-null handle came from duckdb_execute_prepared_arrow and is destroyed once, here.
            unsafe { ffi::duckdb_destroy_arrow(&mut self.0) };
        }
    }
}

fn text_of(text: *const c_char) -> String {
    if text.is_null() {
        return String::new();
    }
    // SAFETY: `text` is not null and points at a NUL-terminated string DuckDB keeps alive while it
    // is copied here.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

/// DuckDB's name for a C API statement type, without the `_STATEMENT` suffix it carries in C++.
fn statement_type_name(kind: ffi::duckdb_statement_type) -> &'static str {
    match kind {
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT => "SELECT",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_INSERT => "INSERT",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_UPDATE => "UPDATE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPLAIN => "EXPLAIN",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DELETE => "DELETE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PREPARE => "PREPARE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CREATE => "CREATE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXECUTE => "EXECUTE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ALTER => "ALTER",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_TRANSACTION => "TRANSACTION",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_COPY => "COPY",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ANALYZE => "ANALYZE",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_VARIABLE_SET => "VARIABLE_SET",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CREATE_FUNC => "CREATE_FUNC",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DROP => "DROP",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPORT => "EXPORT",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA => "PRAGMA",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_VACUUM => "VACUUM",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CALL => "CALL",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SET => "SET",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOAD => "LOAD",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_RELATION => "RELATION",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXTENSION => "EXTENSION",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOGICAL_PLAN => "LOGICAL_PLAN",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ATTACH => "ATTACH",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DETACH => "DETACH",
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_MULTI => "MULTI",
        _ => "INVALID",
    }
}

/// Whether an EXPLAIN runs the statement it explains: `EXPLAIN ANALYZE` (or `ANALYSE`), or
/// `EXPLAIN` with an option list, which can ask for ANALYZE.
fn explain_runs_its_statement(sql: &str) -> bool {
    let text = past_noise(sql);
    let keyword = first_word(text);
    if !keyword.eq_ignore_ascii_case("EXPLAIN") {
        return true;
    }
    let rest = past_noise(&text[keyword.len()..]);
    let next = first_word(rest);
    rest.starts_with('(')
        || next.eq_ignore_ascii_case("ANALYZE")
        || next.eq_ignore_ascii_case("ANALYSE")
}

/// Why a `locked_setup_sql` entry is refused. It does not repeat the entry, which may hold values
/// a client quoted into it.
pub const LOCKED_SETUP_ONLY_VIEWS: &str =
    "locked_setup_sql may hold only CREATE VIEW or CREATE OR REPLACE VIEW statements";

/// Whether `sql` starts, past whitespace and comments, with `CREATE VIEW` or
/// `CREATE OR REPLACE VIEW`. Any other word in their place, `TEMP` and `TABLE` included, fails.
pub fn defines_view(sql: &str) -> bool {
    let mut rest = sql;
    let mut next = || {
        let text = past_noise(rest);
        let word = first_word(text);
        rest = &text[word.len()..];
        word
    };
    if !next().eq_ignore_ascii_case("CREATE") {
        return false;
    }
    let word = next();
    if word.eq_ignore_ascii_case("VIEW") {
        return true;
    }
    word.eq_ignore_ascii_case("OR")
        && next().eq_ignore_ascii_case("REPLACE")
        && next().eq_ignore_ascii_case("VIEW")
}

/// The first word of `sql` past whitespace, comments and empty statements.
fn first_keyword(sql: &str) -> &str {
    first_word(past_noise(sql))
}

/// The word `text` starts with.
fn first_word(text: &str) -> &str {
    let end = text
        .bytes()
        .position(|byte| !(byte.is_ascii_alphanumeric() || byte == b'_'))
        .unwrap_or(text.len());
    &text[..end]
}

/// `sql` past leading whitespace, comments and empty statements (`;`), which DuckDB's parser
/// skips. Block comments nest, as in DuckDB's PostgreSQL-derived scanner.
fn past_noise(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut at = 0;
    loop {
        while at < bytes.len() && (bytes[at].is_ascii_whitespace() || bytes[at] == b';') {
            at += 1;
        }
        if bytes[at..].starts_with(b"--") {
            while at < bytes.len() && bytes[at] != b'\n' {
                at += 1;
            }
        } else if bytes[at..].starts_with(b"/*") {
            let mut depth = 0usize;
            while at < bytes.len() {
                if bytes[at..].starts_with(b"/*") {
                    depth += 1;
                    at += 2;
                } else if bytes[at..].starts_with(b"*/") {
                    depth -= 1;
                    at += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    at += 1;
                }
            }
        } else {
            break;
        }
    }
    &sql[at..]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_a_view_definition_defines_a_view() {
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "create or replace view \"s\".\"v\" AS SELECT 1",
            "  -- a comment\n/* a /* nested */ comment */ CREATE\n OR /* x */ REPLACE VIEW v AS SELECT 1",
        ] {
            assert!(defines_view(sql), "{sql}");
        }
        for sql in [
            "CREATE TEMP VIEW v AS SELECT 1",
            "CREATE TABLE t AS SELECT 1",
            "CREATE OR REPLACE TABLE t AS SELECT 1",
            "CREATE MACRO m() AS TABLE SELECT 1",
            "CREATE SECRET s (TYPE s3)",
            "CREATE OR REPLACE SECRET s (TYPE s3)",
            "CREATE OR VIEW v AS SELECT 1",
            "COPY (SELECT 1) TO 's3://b/k'",
            "INSERT INTO t VALUES (1)",
            "ATTACH 'x.db'",
            "LOAD httpfs",
            "INSTALL httpfs",
            "SET enable_external_access = true",
            "RESET lock_configuration",
            "PRAGMA version",
            "CALL pragma_version()",
            "SELECT 1",
            "VIEW v",
            "",
        ] {
            assert!(!defines_view(sql), "{sql}");
        }
    }

    #[test]
    fn test_first_keyword_skips_whitespace_and_comments() {
        assert_eq!(first_keyword("MERGE INTO t"), "MERGE");
        assert_eq!(first_keyword("  \n\tmerge into t"), "merge");
        assert_eq!(first_keyword("-- note\nMERGE INTO t"), "MERGE");
        assert_eq!(
            first_keyword("/* a /* nested */ MERGE */ COPY FROM DATABASE a TO b"),
            "COPY"
        );
        assert_eq!(first_keyword("/* unterminated"), "");
        assert_eq!(first_keyword(""), "");
        assert_eq!(first_keyword(" ;; -- note\n; MERGE INTO t"), "MERGE");
    }

    #[test]
    fn test_explain_analyze_is_told_from_a_plain_explain() {
        for sql in [
            "EXPLAIN ANALYZE DELETE FROM t",
            "explain analyse DELETE FROM t",
            "EXPLAIN (ANALYZE) SELECT 1",
            "EXPLAIN (FORMAT json) SELECT 1",
            "/* c */ EXPLAIN -- c\n ANALYZE DELETE FROM t",
            "SELECT 1",
        ] {
            assert!(explain_runs_its_statement(sql), "{sql}");
        }
        for sql in [
            "EXPLAIN DELETE FROM t",
            "; explain /* ANALYZE */ SELECT analyze FROM t",
        ] {
            assert!(!explain_runs_its_statement(sql), "{sql}");
        }
    }
}
