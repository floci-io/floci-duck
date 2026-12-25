# Project Memory: floci-duck Sidecar

## Project Vision
`floci-duck` is a high-performance Rust sidecar designed to provide local AWS Athena and Firehose emulation. It wraps the DuckDB engine to execute SQL queries and handle S3 data transformations locally, primarily for testing and development environments within the `floci` ecosystem.

## Core Architecture
- **Web Layer:** Axum/Tokio HTTP server handling POST requests.
- **Engine:** DuckDB (using the `bundled` feature for a zero-dependency static build).
- **Isolation:** Each request gets a fresh in-memory database (persistent secrets off) and runs on one C API session (`src/session.rs`). The trusted phase (S3 settings, `LOAD httpfs`/`icu`, `setup_sql`) runs first; then `lock_down` limits file and URL access to `s3://` plus `allowed_prefixes`, turns off external access and locks the configuration, and `Session::prepare_allowed` admits only one statement of an allowed type (no `CREATE SECRET`). Once locked, a request's HTTP traffic goes through its own `egress::Egress` proxy, which connects only to the S3 endpoint's host and the hosts of its `http(s)://` `allowed_prefixes` (httpfs honours `?s3_endpoint=` in an `s3://` path and follows redirects, which `allowed_directories` cannot see); `main` drops `NO_PROXY` so curl cannot go around it. `ATTACH`, `EXECUTE` and `EXPLAIN ANALYZE` are refused whatever the request allows. `locked_setup_sql` runs after `lock_down` and before `sql`, each entry one view definition (`session::defines_view`, then `Session::prepare_view`): `CREATE VIEW` or `CREATE OR REPLACE VIEW` alone, so a client's views bind their reads under the lockdown. A setup that locks the configuration itself is kept only if no URL is reachable. Before any of that, `check_single_statements` counts the statements of `sql` and `followup_sql` on a separate database opened with external access off and its configuration locked: extracting statements expands a PRAGMA, and `IMPORT DATABASE` becomes one that reads `schema.sql` and `load.sql` from the directory it names. A refusal is a `session::Refused` error, answered with HTTP 400.
- **Auth:** with `FLOCI_DUCK_TOKEN` set, `/query` and `/execute` require `Authorization: Bearer <token>` (`src/auth.rs`); `/health` stays open. Set but empty or not UTF-8 stops startup.
- **S3 Compatibility:** Uses the `httpfs` extension to interact with S3-compatible storage (like Floci).
- **Concurrency:** DuckDB queries run in `tokio::task::spawn_blocking` to avoid blocking the async runtime.

## API Interface
- **Endpoint:** `POST /execute`
- **Body limit:** 1 MB
- **Headers:**
  - `X-Correlation-ID` (optional): propagated through all logs for the request; auto-generated (UUID v4) if absent.
- **Payload Schema:**
  ```json
  {
    "sql": "string",
    "s3_endpoint": "string",
    "s3_region": "string (optional)",
    "s3_access_key": "string (optional)",
    "s3_secret_key": "string (optional)",
    "s3_use_ssl": "bool (optional)",
    "s3_url_style": "string (optional)",
    "output_s3_path": "string (optional)",
    "setup_sql": "string (optional)",
    "locked_setup_sql": ["string (optional)"],
    "typed_values": "bool (optional, /query)",
    "followup_sql": "string (optional, /query)",
    "arrow_ipc": "bool (optional, /query)",
    "variables": { "key": "value" },
    "allowed_statement_types": ["SELECT"],
    "allowed_prefixes": ["string"]
  }
  ```
- **Athena Mode:** Triggered by `output_s3_path` (an `s3://` path). Wraps the single query in `sql` in a `COPY (...) TO 'path' (FORMAT CSV, HEADER)` statement.
- **Firehose Mode:** Triggered when `output_s3_path` is absent. Runs `sql` as provided, if it is one statement of an allowed type.
- **`/query` results:** responses list `columns` (name and exact DuckDB type from `DESCRIBE`). `typed_values` encodes values losslessly, `followup_sql` runs a second statement in the same session and returns it as `followup`, and `arrow_ipc` returns base64 Arrow IPC messages in `arrow` instead of JSON rows. See the README for the encodings.
- **Zoned timestamp types:** a type name `tstz_<encoded zone>` (e.g. `tstz_Asia_sTokyo`) found in a request's SQL is registered for that request as an alias of `TIMESTAMP WITH TIME ZONE`, so the zone reaches `DESCRIBE` and `columns`. The encoding is in the README.
- **Variable substitution:** `{{key}}` placeholders in `sql` and `setup_sql` are replaced with values from the `variables` map before execution.

## Build & Deployment
- **Targets:** `x86_64-unknown-linux-gnu` (amd64) and `aarch64-unknown-linux-gnu` (arm64), built inside `rust:slim-bookworm` to match the glibc version of the runtime image.
- **Base Image:** `gcr.io/distroless/cc-debian12` (minimal, non-root, includes glibc).
- **CI:** `semver.yml` runs semantic-release on push to main, creating a version tag. `release.yml` triggers on that tag to build binaries and push a multi-arch Docker image.

## Local Development Stack (`docker-compose.yml`)
1. **`floci`**: Acts as the AWS S3 emulator (port 4566).
2. **`floci-duck`**: The sidecar service (port 3000).

## Environment Variables
- `FLOCI_DUCK_PORT`: HTTP server port (default: 3000).
- `FLOCI_DUCK_EXT_DIR`: Path to a local directory for DuckDB extensions (for offline use).
- `FLOCI_DUCK_LOG`: Logging level (e.g., `info`, `debug`).
- `FLOCI_DUCK_TOKEN`: Bearer token required on `/query` and `/execute` (unset: open, with a startup warning; set but empty, or a token a Bearer header cannot carry: floci-duck does not start).
- `FLOCI_DUCK_TOKEN_FILE`: a file holding that token instead, one trailing newline left out (`auth::token_from_file`); not a regular file, over 4096 bytes, unreadable, empty or multi-line, or set beside `FLOCI_DUCK_TOKEN`: floci-duck does not start. Either variable's token must be printable ASCII with no space or tab at its end (`auth::presentable`), or floci-duck does not start.
- `FLOCI_DUCK_S3_REGION`: Default S3 region (default: `us-east-1`).
- `FLOCI_DUCK_S3_ACCESS_KEY`: Default S3 access key (default: `flociadmin`).
- `FLOCI_DUCK_S3_SECRET_KEY`: Default S3 secret key (default: `flociadmin`).
- `FLOCI_DUCK_S3_USE_SSL`: Default S3 SSL usage (default: derived from endpoint scheme).
- `FLOCI_DUCK_S3_URL_STYLE`: Default S3 URL style (default: `path`).

## Testing Strategy
- Unit tests in `src/executor.rs` verify SQL wrapping, variable substitution, SQL escaping, and the lockdown: one test per denied primitive (local files, URLs, extensions, settings, secrets, several statements, disallowed types) and the allowed set (`s3://` and listed prefixes, state left by `setup_sql`). The proxy is tested against loopback HTTP servers (`egress::testing::Origin`): an `s3://` path naming another endpoint and a redirect off a listed prefix never reach the other server. Tests that need `httpfs` or `iceberg` install them. CI sets the test-only `FLOCI_DUCK_TEST_REQUIRE_EXTENSIONS=1`, making an unavailable extension fail the affected test. Offline local runs may leave it unset and skip with an explicit message.
- `local/test_floci.sh` provides a CLI-based integration test for both Firehose and Athena modes.
