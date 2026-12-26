# Floci Duck

[![Release](https://github.com/floci-io/floci-duck/actions/workflows/release.yml/badge.svg)](https://github.com/floci-io/floci-duck/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A lightweight DuckDB-powered executor sidecar for [Floci](https://github.com/floci-io/floci). It provides an HTTP interface to execute SQL queries using DuckDB, with built-in support for S3-compatible storage via the `httpfs` extension.

## Features

- **DuckDB Integration**: Leverages the high-performance DuckDB engine.
- **S3 Support**: Built-in integration with S3-compatible storage.
- **Firehose Mode**: Direct SQL execution for DDL/DML operations.
- **Athena Mode**: Automated query result export to S3 in CSV format (similar to AWS Athena).
- **S3 Select Mode**: Execute a query and return rows as JSON via `/query`.
- **BigQuery compatibility functions**: Built-in shims cover FarmHash, IP/`BYTES` helpers, HLL++ sketches, JSON arrays, and `TO_JSON_STRING`-style serialization.
- **Parquet Support**: Read and write Parquet files directly from/to S3.
- **Correlation ID Tracing**: Every request is tagged with a correlation ID propagated through all log lines.
- **Lightweight**: Written in Rust for minimal overhead and high performance.

## Getting Started

### Prerequisites

- [Docker](https://www.docker.com/) and [Docker Compose](https://docs.docker.com/compose/)
- Alternatively, [Rust](https://www.rust-lang.org/) for local development.

### Running with Docker Compose

The easiest way to get started is using the provided `docker-compose.yml`, which spins up both Floci and Floci Duck.

```bash
docker-compose up --build
```

The executor will be available at `http://localhost:3000`.

### Local Build and Run

The build needs `protoc` (provided by the `protobuf-compiler` package on Debian/Ubuntu) because
the `zetasketch-rs` dependency generates its protobuf bindings at compile time.

```bash
cargo build --release
./target/release/floci-duck
```

### Startup behaviour

On startup, floci-duck runs a **preflight check** that installs the `httpfs` and `icu` DuckDB
extensions to local disk. This ensures every subsequent request can load the extension instantly
without a network download.

```
INFO floci_duck::executor: Preflight: installing DuckDB extensions...
INFO floci_duck::executor: Preflight: DuckDB extensions installed successfully
INFO floci_duck: Starting floci-duck sidecar on 0.0.0.0:3000
```

If the preflight fails (for example, there is no network on first boot), a warning is logged and
`httpfs` is installed on the first request that needs S3 access.

### What a request's SQL can reach

Every request runs in a fresh in-memory database, in two phases:

1. **Trusted phase.** The request's S3 settings, `LOAD httpfs` and `LOAD icu`, then `setup_sql`,
   which may do anything DuckDB allows: install and load extensions, attach catalogs, create
   secrets, read local files.
2. **Locked phase.** Before `sql` and `followup_sql` run, the database is locked down:
   - files and URLs are reachable only under `s3://` and the request's `allowed_prefixes`;
   - HTTP goes only to the host of the S3 endpoint and the hosts of the `http://` and `https://`
     entries of `allowed_prefixes`. The request's traffic goes through a proxy inside floci-duck
     that connects to those hosts alone, so neither an `s3://` path that names another endpoint in
     its query string (`?s3_endpoint=...`, which httpfs honours) nor a redirect can take it
     elsewhere;
   - no extension can be installed or loaded, so a query has only what the trusted phase loaded;
   - no setting can change, so S3 reads and writes keep the endpoint and credentials of the request;
   - each of `sql` and `followup_sql` must be exactly one statement of a type
     `allowed_statement_types` names (`SELECT` alone by default). A `CREATE SECRET` is refused even
     when `CREATE` is allowed, since a secret could send `s3://` traffic elsewhere, and `ATTACH`,
     `EXECUTE` and `EXPLAIN ANALYZE` are refused whatever the list says: the first adds a catalog or
     database of the statement's choosing (attach what a request needs in `setup_sql`), and the
     other two run a statement whose type was never checked.
   - `locked_setup_sql` runs first, after the lockdown and before `sql`: each entry exactly one
     `CREATE VIEW` or `CREATE OR REPLACE VIEW` statement, and nothing else, so a client can define
     its views under the locked configuration. A view binds its query as it is created, so what
     that query reads goes through the same limits as `sql`. Any other statement in an entry,
     `CREATE SECRET`, `COPY`, `INSERT`, `ATTACH`, `LOAD`, `INSTALL`, `SET`, `PRAGMA`, `CALL`,
     `CREATE TABLE` and `CREATE MACRO` among them, is refused before any of the request's SQL runs.

Secrets are never persisted to disk. A request that fails these checks gets HTTP `400`; a statement
DuckDB fails to run gets `500`. An empty `allowed_prefixes` entry, an `output_s3_path` that is not
`s3://`, a `sql`, `followup_sql` or `locked_setup_sql` entry of more than one statement, and a
`locked_setup_sql` entry that is not a view definition are refused before `setup_sql` runs. A statement's type is checked once it binds, just before it runs, so a `followup_sql` of a
type the request does not allow is refused after `sql` has run.

A `setup_sql` that locks the configuration itself, as floci-gcp's does, keeps its own settings, since
the proxy can no longer be set: the request is refused unless that configuration leaves external
access off and allows nothing but local paths, so no URL can be reached at all.

The API is meant for a trusted service in front of it, such as Floci or floci-gcp. Everything in a
request other than the text of `sql` and `followup_sql` decides what that text may do: `setup_sql`,
the `variables` substituted into it, the S3 settings, `allowed_statement_types` and
`allowed_prefixes` must come from the caller itself, never from the caller's users.
`allowed_prefixes` are matched as text and DuckDB does not resolve `..` in a URL, so list only
prefixes whose whole host the queries may reach. An empty entry would admit every path relative to
the working directory, so it is refused.

floci-duck removes `NO_PROXY` and `no_proxy` from its environment at startup: DuckDB's HTTP client
would otherwise connect to the hosts they name directly, around the proxy.

### API token

When `FLOCI_DUCK_TOKEN` is set, `/query` and `/execute` require `Authorization: Bearer <token>` and
answer `401` without it; `/health` stays open. When it is not set, the API is open to anyone who can
reach the port, and a warning is logged at startup. When it is set but empty, or not UTF-8,
floci-duck refuses to start rather than leave the API open. Set it once the client sends the token:
until then the client's requests are answered `401`.

The token can be supplied from a file instead: `FLOCI_DUCK_TOKEN_FILE` names a file whose content,
one trailing newline left out, is the token. floci-duck refuses to start when the path is not a
regular file once symlinks are followed (a FIFO or a device), when the file is larger than 4096
bytes, cannot be read, is not UTF-8, holds no token or holds more than one line, and when both
`FLOCI_DUCK_TOKEN` and `FLOCI_DUCK_TOKEN_FILE` are set.

Either way, the token must be one an `Authorization` header can carry: printable ASCII, spaces and
tabs allowed inside it and at its start but not at its end. floci-duck refuses to start with any other token
(one with a NUL or a non-ASCII character, say), which no request could present.

---

## SQL compatibility helpers

Each request receives a fresh in-memory DuckDB connection with the following compatibility
helpers registered. Function names are case-insensitive, as in DuckDB. They are intended for
SQL translated from BigQuery; the `floci_` names below are also available when issuing DuckDB SQL
directly.

| Helper | Inputs and behavior |
| :--- | :--- |
| `farm_fingerprint(value)` | FarmHash Fingerprint64 for `VARCHAR` or `BLOB`; returns signed `BIGINT`, matching BigQuery `FARM_FINGERPRINT`. |
| `floci_length(value)` | Character count for `VARCHAR`; byte count for `BLOB`. |
| `floci_byte_length(value)` | Byte count for `VARCHAR` or `BLOB`. |
| `ip_from_string(text)`, `safe_ip_from_string(text)` | Parse IPv4 or IPv6 text into a 4- or 16-byte `BLOB`. The `safe_` form returns `NULL` for invalid input; the other form errors with BigQuery's `NET.IP_FROM_STRING() encountered an unparseable IP-address: <text>`. |
| `ip_to_string(bytes)` | Render a 4- or 16-byte IP `BLOB`; other widths are errors quoting BigQuery's message. |
| `ip_trunc(bytes, prefix_length)` | Zero host bits in a 4- or 16-byte IP `BLOB`; validates the address width and prefix length with BigQuery's messages. |
| `BLOB << BIGINT`, `BLOB & BLOB` | Fixed-width, big-endian byte shift and bitwise AND. Shifts must be non-negative; AND operands must have equal widths. |
| `bit_count(BLOB)`, `repeat(BLOB, BIGINT)`, `concat(BLOB, ...)` | Byte-oriented versions of these helpers. `repeat` rejects negative counts; `concat` accepts two through eight `BLOB` arguments. |
| `floci_hll_init(value[, precision])` | Aggregate that builds a BigQuery-compatible ZetaSketch HLL++ `BLOB` as rows arrive, over `VARCHAR`, `BLOB` or signed integer values, with BigQuery's precision range of 10 to 24 (the sketch bytes match the ones BigQuery produces for the same input). The precision defaults to 15. An all-`NULL` group produces `NULL`; `DECIMAL` values are rejected. |
| `floci_hll_extract(sketch)` | Returns the approximate cardinality of an HLL++ sketch; `NULL` returns `0`. |
| `floci_hll_merge(sketch)`, `floci_hll_merge_partial(sketch)` | Aggregates that merge the HLL++ `BLOB` of each row as it arrives, returning the estimate or a serialized merged sketch. A group with no sketch yields `0` and `NULL`, respectively, and sketches of incompatible types are rejected rather than merged into a partial answer. |
| `json_extract_array(input[, path])` | Returns a list suitable for `UNNEST`; a `VARCHAR` input returns `VARCHAR[]` and a `JSON` input returns `JSON[]`. The default path is `$`. |
| `floci_to_json_string(value[, pretty_print])` | Serializes scalars and nested DuckDB values to JSON. `TIMESTAMPTZ` values are UTC ISO-8601 strings; `TIMESTAMP` values have no offset; `DECIMAL` values follow BigQuery, as a JSON string with the trailing zeros dropped when the value has a fractional part and as a JSON number when it is integral, quoted when a JSON number cannot hold it exactly (an absolute value beyond 2^53). A `NULL` value serializes as the JSON text `null`; a `NULL` `pretty_print` returns `NULL`. |

For example:

```sql
SELECT
  farm_fingerprint('1footrue'),
  ip_to_string(ip_from_string('192.0.2.1')),
  floci_to_json_string({'at': TIMESTAMPTZ '2024-01-02 03:04:05+00'});
```

### Zoned timestamp types

DuckDB's `TIMESTAMP WITH TIME ZONE` holds an instant and no zone, so a value cannot say which zone
it is meant to be shown in. For SQL translated from an engine whose values do keep their zone
(Trino's `timestamp with time zone`), the zone can travel in the type instead. A type name of the
form `tstz_<zone>` is an alias of `TIMESTAMP WITH TIME ZONE` for that zone:

```sql
WITH events AS (
  SELECT CAST(TIMESTAMPTZ '2026-12-02 20:00:00+00' AS tstz_Asia_sTokyo) AS at
)
SELECT max(at) AS latest FROM events;
-- columns: [{"name": "latest", "type": "tstz_Asia_sTokyo"}]
```

The value is the same instant, stored and encoded exactly as the base type. Only the type name
differs, and the caller reads the zone back from it. `<zone>` is the zone name with ASCII letters
and digits kept as they are and every other character escaped:

| In the zone name | In the type name |
| :--- | :--- |
| `_` | `__` |
| `/` | `_s` |
| `-` | `_m` |
| `+` | `_p` |
| `:` | `_c` |
| any other byte | `_x` and two hex digits, e.g. `_x2e` for `.` |

So `Asia/Tokyo` is `tstz_Asia_sTokyo`, `America/Argentina/Buenos_Aires` is
`tstz_America_sArgentina_sBuenos__Aires`, `Etc/GMT+9` is `tstz_Etc_sGMT_p9` and `+05:45` is
`tstz__p05_c45`. To decode, drop `tstz_` and read left to right: an underscore starts an escape,
anything else is a literal character.

- The types a request can use are the ones its `setup_sql`, `sql` and `followup_sql` name (after
  variable substitution). Any zone name is accepted: the name is a label and is not checked against
  a time zone database. A request that names none is not affected. Every word of this shape counts,
  also in a comment, a string or a column name, and ICU is loaded for a request that has one.
- Type names are case-insensitive, as in DuckDB. The type is reported in the canonical spelling
  above, with the letters of the zone as the request first wrote them.
- The alias is kept by `typeof`, `DESCRIBE` and `columns` through CTEs, subqueries, views,
  `COALESCE`, `min`/`max`, window functions, `UNION`, `GROUP BY`, `DISTINCT`, `ORDER BY`, lists and
  structs.
- Comparison, `BETWEEN`, `IN` over a list, joins, grouping and `DISTINCT` compare the instants,
  against the base type and against another zone's alias.
- An alias converts to `TIMESTAMP WITH TIME ZONE` implicitly, so functions that take the base type
  accept it. They answer as they do for the base type and return the base type: `at + INTERVAL 1
  HOUR` and `date_trunc('hour', at)` no longer carry the zone, and `hour(at)` reads the session
  time zone, not the zone in the type name. Cast the result back to the alias to keep the zone.
- Where an alias meets another type in one expression, the result has one type. With the base type
  it is the alias, whichever comes first, so `SELECT base UNION ALL SELECT at` reports every row
  under the alias. With two zones it is the first for `COALESCE` and set operations and the last
  for `CASE`.
- Written to CSV or Parquet, the column is a plain `TIMESTAMP WITH TIME ZONE`.

An alias does not get the conversions the ICU extension provides for the base type, and DuckDB
plans a few casts without the ones registered for the alias. Until they are covered, cast to
`TIMESTAMP WITH TIME ZONE` first in these places:

| Expression on an alias `at` | What happens | Instead |
| :--- | :--- | :--- |
| `at IN (SELECT ...)`, `at = ANY (SELECT ...)`, `at >= ALL (SELECT ...)` where the subquery returns the base type or another zone | fails with `Unimplemented type for cast` | cast `at`, or the subquery column, so both sides have one type |
| `OVER (ORDER BY at RANGE BETWEEN INTERVAL ...)` | fails the same way | `ORDER BY CAST(at AS TIMESTAMP WITH TIME ZONE)` |
| `lag(at, 1, <default of another type>)`, `lead` likewise | fails the same way | cast the default to the alias |
| `CAST(at AS DATE)`, `date(at)` | fails the same way; `TRY_CAST` gives `NULL` | `CAST(CAST(at AS TIMESTAMP WITH TIME ZONE) AS DATE)` |
| `CAST('2026-12-02 09:00:00 Asia/Tokyo' AS tstz_Asia_sTokyo)`, or comparing `at` with such a string | fails: a string that names a zone is not read | cast the string to the base type first |
| `CAST(at AS VARCHAR)`, `CAST(at AS TIMESTAMP)`, and a `TIMESTAMP`, `DATE` or string without offset cast to or compared with `at` | uses UTC, where the base type uses the session time zone | the same under `SET TimeZone = 'UTC'`; otherwise go through the base type |

A request that names more than 32 zones gets no casts between two of them: comparing or combining
two different zones then fails with `Unimplemented type for cast`, and each still works with the
base type. A request that names more than 1000 is refused.

---

## API Reference

### GET `/health`

Returns `200 OK` with body `OK`. Used for liveness checks.

---

### POST `/query`

Executes a SQL query and returns the result rows as a JSON array. Useful for reading data from S3 (CSV, Parquet, JSON) or running analytical queries inline.

#### Request Body

> **Note**: S3 credentials are optional if the corresponding `FLOCI_DUCK_S3_*` environment variables are set.

| Field | Type | Description |
| :--- | :--- | :--- |
| `sql` | String | The SQL query to execute. |
| `s3_endpoint` | String | S3-compatible endpoint (e.g., `http://floci:4566`). |
| `s3_region` | String (Optional) | S3 region. Defaults to `FLOCI_DUCK_S3_REGION` or `us-east-1`. |
| `s3_access_key` | String (Optional) | S3 access key ID. |
| `s3_secret_key` | String (Optional) | S3 secret access key. |
| `s3_use_ssl` | Boolean (Optional) | Use SSL. Auto-detected from the endpoint scheme if omitted. |
| `s3_url_style` | String (Optional) | `path` or `vhost`. Default: `path`. |
| `setup_sql` | String (Optional) | Trusted SQL executed before the lockdown and the main query: use it to create views, temp tables, attach catalogs or load extensions. |
| `locked_setup_sql` | Array of strings (Optional) | View definitions run after the lockdown and before the main query, one `CREATE VIEW` or `CREATE OR REPLACE VIEW` statement each: the reads a view binds go through the request's limits. |
| `typed_values` | Boolean (Optional) | Encode row values losslessly (see below). Default: `false`. |
| `followup_sql` | String (Optional) | A second statement run after `sql` in the same session; its result is returned as `followup` (`{ "columns": [...], "rows": [...] }`). Useful to read a table a DML statement just changed. Held to `allowed_statement_types` like `sql`. |
| `allowed_statement_types` | String array (Optional) | The statement types `sql` and `followup_sql` may be, by DuckDB's names: `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE_INTO`, `COPY`, `CREATE`, `EXPLAIN`, ... Default: `["SELECT"]`. |
| `allowed_prefixes` | String array (Optional) | Path or URL prefixes the statements may read and write besides `s3://`, e.g. `http://staging:8080/files/`; an `http://` or `https://` prefix also lets the request connect to its host. An empty entry is refused. |
| `arrow_ipc` | Boolean (Optional) | Return the `sql` result as Arrow IPC instead of JSON rows: `arrow.schema` is a base64 encapsulated IPC schema message and each `arrow.batches[i].data` a base64 encapsulated record batch message (with its `row_count`). `rows` is empty. |

#### Response Body

```json
{
  "status": "success",
  "columns": [
    { "name": "id", "type": "INTEGER" },
    { "name": "name", "type": "VARCHAR" },
    { "name": "amount", "type": "DECIMAL(10,2)" }
  ],
  "rows": [
    { "id": 1, "name": "Alice", "amount": 99.5 },
    { "id": 2, "name": "Bob",   "amount": 150.0 }
  ]
}
```

`columns` lists every result column in order, with its DuckDB SQL type as `DESCRIBE` prints it
(`DECIMAL(38,9)`, `TIMESTAMP WITH TIME ZONE`, `INTEGER[]`, `STRUCT("x" INTEGER)`, ...). It is
present even when the query returns no rows. A [zoned timestamp type](#zoned-timestamp-types) is
reported by its own name, e.g. `tstz_Asia_sTokyo`.

JSON row keys are unique. The first occurrence of a column name keeps its name; later occurrences
receive `_1`, `_2`, and so on, skipping names already present in the result. For example,
`SELECT 1 AS id, 2 AS id, 3 AS id_1` returns the row `{"id": 1, "id_2": 2, "id_1": 3}`.
Column metadata always retains the original SQL `name`, including duplicates. A column whose
JSON key differs includes `row_key` (the second column above has `"name": "id", "row_key": "id_2"`).
Read a row using `row_key` when present, or `name` otherwise. Keeping the original names lets
consumers validate duplicates and apply their SQL dialect's naming rules. This also applies to
follow-up JSON results. Arrow IPC retains the original positional schema and omits `row_key`.

On error, `status` is `"error"` and `message` contains the details. The `columns` and `rows` fields are omitted on error.
The HTTP status is `400` for a request refused before its SQL ran and `500` for a statement that failed.

#### Value encoding

By default, values keep the original encoding: numbers and strings as JSON scalars, decimals as
JSON numbers (floating point), and dates, timestamps, intervals, lists and structs as a
placeholder naming their Arrow type. Existing callers rely on this, so it does not change.

With `"typed_values": true`, every value is encoded without loss:

| DuckDB type | JSON value |
| :--- | :--- |
| integers, `BOOLEAN`, `VARCHAR` | number, boolean, string |
| `FLOAT`, `DOUBLE` | number; `"NaN"`, `"Infinity"`, `"-Infinity"` for non-finite values |
| `DECIMAL`, `HUGEINT` | exact decimal string, e.g. `"1.250000000"` |
| `DATE`, `TIME` | `"2024-01-02"`, `"03:04:05.123456"` |
| `TIMESTAMP` | ISO-8601 without offset, e.g. `"2024-01-02T03:04:05.5"` |
| `TIMESTAMP WITH TIME ZONE` | ISO-8601 UTC instant, e.g. `"2024-01-02T03:04:05.5Z"` |
| `BLOB` | base64 string |
| `LIST`, `STRUCT` | JSON array, JSON object (nested values follow the same rules) |
| `MAP` | array of `{"key": ..., "value": ...}` |

For every timestamp precision, positive and negative infinity are encoded as `"infinity"` and
`"-infinity"`. A finite timestamp outside the supported datetime formatter range produces an
error response. This rule also applies to timestamps inside lists, structs, and maps; JSON `null`
represents SQL `NULL`.

#### Example: Read a Parquet file from S3

```json
{
  "sql": "SELECT * FROM 's3://my-bucket/data/sales.parquet' WHERE amount > 100",
  "s3_endpoint": "http://floci:4566"
}
```

#### Example: Query with `setup_sql`

Use `setup_sql` to define a view or register a data source before the main query runs. Both statements execute within the same DuckDB session.

```json
{
  "sql": "SELECT region, SUM(amount) AS total FROM sales GROUP BY region",
  "s3_endpoint": "http://floci:4566",
  "setup_sql": "CREATE VIEW sales AS SELECT * FROM 's3://my-bucket/data/sales.parquet';"
}
```

---

### POST `/execute`

Executes a SQL statement with no row output (fire-and-forget). Supports two modes:

- **Firehose mode** — runs one statement of the types `allowed_statement_types` names (DDL, DML, COPY, etc.)
- **Athena mode** — wraps the query in a `COPY … TO … FORMAT CSV` and writes results to S3; `sql` must be one query and `output_s3_path` an `s3://` path

#### Request Body

> **Note**: S3 credentials are optional if the corresponding `FLOCI_DUCK_S3_*` environment variables are set.

| Field | Type | Description |
| :--- | :--- | :--- |
| `sql` | String | The SQL statement to execute. |
| `s3_endpoint` | String | S3-compatible endpoint (e.g., `http://floci:4566`). |
| `s3_region` | String (Optional) | S3 region. Defaults to `FLOCI_DUCK_S3_REGION` or `us-east-1`. |
| `s3_access_key` | String (Optional) | S3 access key ID. |
| `s3_secret_key` | String (Optional) | S3 secret access key. |
| `s3_use_ssl` | Boolean (Optional) | Use SSL. Auto-detected from the endpoint scheme if omitted. |
| `s3_url_style` | String (Optional) | `path` or `vhost`. Default: `path`. |
| `output_s3_path` | String (Optional) | If provided, enables **Athena Mode** — results are exported to this S3 path as CSV. |
| `setup_sql` | String (Optional) | Trusted SQL executed before the lockdown and the main statement. |
| `locked_setup_sql` | Array of strings (Optional) | View definitions run after the lockdown and before the main statement, one `CREATE VIEW` or `CREATE OR REPLACE VIEW` statement each. |
| `variables` | Map (Optional) | Key-value pairs substituted into the SQL as `{{key}}` placeholders. |
| `allowed_statement_types` | String array (Optional) | The statement types `sql` may be in Firehose mode, by DuckDB's names. Default: `["SELECT"]`. |
| `allowed_prefixes` | String array (Optional) | Path or URL prefixes the statements may read and write besides `s3://`. An empty entry is refused. |

#### Response Body

```json
{ "status": "success" }
```

On error, `status` is `"error"` and `message` contains the details, with HTTP `400` for a request
refused before its SQL ran and `500` for a statement that failed.

#### Example: Firehose Mode (Direct SQL)

```json
{
  "sql": "CREATE TABLE users AS SELECT * FROM read_csv_auto('s3://bucket/data.csv');",
  "s3_endpoint": "http://floci:4566",
  "allowed_statement_types": ["CREATE"]
}
```

#### Example: Athena Mode (Query with S3 Output)

```json
{
  "sql": "SELECT name, count(*) FROM users GROUP BY 1",
  "s3_endpoint": "http://floci:4566",
  "s3_region": "us-east-1",
  "output_s3_path": "s3://results-bucket/report.csv"
}
```

#### Example: Variable substitution

```json
{
  "sql": "SELECT * FROM 's3://my-bucket/{{env}}/data.parquet'",
  "s3_endpoint": "http://floci:4566",
  "variables": { "env": "production" }
}
```

---

## Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `FLOCI_DUCK_PORT` | `3000` | Port the server listens on. |
| `FLOCI_DUCK_LOG` | `info` | Log level (`error`, `warn`, `info`, `debug`, `trace`). |
| `FLOCI_DUCK_TOKEN` | _(unset)_ | Bearer token `/query` and `/execute` require. Unset leaves them open; set but empty stops startup (see [API token](#api-token)). |
| `FLOCI_DUCK_TOKEN_FILE` | _(unset)_ | File holding that token, one trailing newline left out, in place of `FLOCI_DUCK_TOKEN`. A path that is not a regular file, a file over 4096 bytes, one that cannot be read or holds no usable token, or both set, stops startup. |
| `FLOCI_DUCK_EXT_DIR` | _(DuckDB default)_ | Override the DuckDB extension directory (useful in Docker to persist extensions across restarts). |
| `FLOCI_DUCK_S3_REGION` | `us-east-1` | Default S3 region. |
| `FLOCI_DUCK_S3_ACCESS_KEY` | `flociadmin` | Default S3 access key ID. |
| `FLOCI_DUCK_S3_SECRET_KEY` | `flociadmin` | Default S3 secret access key. |
| `FLOCI_DUCK_S3_USE_SSL` | auto | Default SSL usage. Auto-detected from the endpoint scheme if not set. |
| `FLOCI_DUCK_S3_URL_STYLE` | `path` | Default S3 URL style (`path` or `vhost`). |

---

## Observability

### Correlation ID

Every request is assigned a **correlation ID** — either taken from the incoming `x-correlation-id` header or auto-generated as a UUID v4. The ID is propagated through every log line produced by that request, including logs emitted deep inside the executor.

#### Log format

The correlation ID appears as a bare value inside the span context — no `key=` prefix:

```
INFO execute{0232f4ad-4ea6-4b24-99e9-4f478998b848}: floci_duck::handlers: Received execute request
INFO execute{0232f4ad-4ea6-4b24-99e9-4f478998b848}: floci_duck::executor: Configuring S3: endpoint=floci:4566, region=us-east-1
INFO execute{0232f4ad-4ea6-4b24-99e9-4f478998b848}: floci_duck::executor: Firehose mode detected. Running raw SQL.
INFO execute{0232f4ad-4ea6-4b24-99e9-4f478998b848}: floci_duck::executor: Executing final SQL: SELECT ...
INFO execute{0232f4ad-4ea6-4b24-99e9-4f478998b848}: floci_duck::handlers: Query executed successfully

INFO query{3e4adc71-366f-4cf7-8ce9-41d441d7e755}: floci_duck::handlers: Received query request
INFO query{3e4adc71-366f-4cf7-8ce9-41d441d7e755}: floci_duck::executor: Configuring S3: endpoint=floci:4566, region=us-east-1
INFO query{3e4adc71-366f-4cf7-8ce9-41d441d7e755}: floci_duck::executor: Executing query SQL: SELECT * FROM ...
INFO query{3e4adc71-366f-4cf7-8ce9-41d441d7e755}: floci_duck::executor: Query returned 4 rows
INFO query{3e4adc71-366f-4cf7-8ce9-41d441d7e755}: floci_duck::handlers: Query returned 4 rows
```

#### Passing a correlation ID from the client

```bash
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -H "x-correlation-id: my-trace-id-123" \
  -d '{ "sql": "SELECT 1", "s3_endpoint": "http://floci:4566" }'
```

If the header is omitted, a UUID v4 is generated automatically.

---

## Development

### Testing

Pull requests run Rust tests, Rust formatting checks, and CLI regression tests through the CI
workflow. Run the same checks locally with:

```bash
FLOCI_DUCK_TEST_REQUIRE_EXTENSIONS=1 cargo test --locked
cargo fmt --all -- --check
python3 -m unittest discover -s tests -v
```

CI sets `FLOCI_DUCK_TEST_REQUIRE_EXTENSIONS=1` so an unavailable `httpfs` or `iceberg`
extension fails the affected test. Unset the variable for offline local runs, where those tests
may skip with an explicit message. This setting is test-only and does not change server startup.

The CLI regression tests need Python 3, Bash, and `jq`. They use deterministic curl responses
and do not need a running sidecar or S3 service.

`duck-test` is the integration test CLI for floci-duck. It covers all endpoints and scenarios in named suites.

#### Prerequisites

- A running floci-duck server (`make run` or `docker-compose up`)
- `jq` and `curl` (always required)
- `aws` CLI (required for `init`, `parquet`, and `validate` suites)

#### Quick start

```bash
# Bring up infrastructure and create S3 resources
make dev-infra

# Run all test suites
./duck-test all

# Run specific suites
./duck-test health query
./duck-test parquet --bucket my-bucket

# Verbose output (prints full JSON responses)
./duck-test all -v
```

#### Suites

| Suite | What it tests |
| :--- | :--- |
| `init` | Creates the S3 bucket and lists resources |
| `health` | Server liveness (`GET /health`) |
| `query` | `/query` endpoint — basic SELECT, NULLs, numeric types, column types, `setup_sql`, `typed_values`, `followup_sql`, `arrow_ipc`, correlation ID, error handling |
| `execute` | `/execute` endpoint — firehose mode, athena mode (CSV → S3), variable substitution |
| `parquet` | Full S3 round-trip: write Parquet, SELECT *, filter, aggregate, DESCRIBE schema |
| `http` | `httpfs` extension loads and S3 settings are applied |
| `validate` | Downloads the latest result file from S3 and prints it |
| `all` | Runs every suite in order |

#### Options

```
./duck-test [OPTIONS] <SUITE> [SUITE...]

  --url URL              floci-duck server URL        [default: http://localhost:3000]
  --s3-endpoint URL      S3 endpoint (server-facing)  [default: http://floci:4566]
  --s3-endpoint-cli URL  S3 endpoint (aws CLI / host) [default: http://localhost:4566]
  --s3-region REGION     S3 region                    [default: us-east-1]
  --s3-access-key KEY    S3 access key                [default: flociadmin]
  --s3-secret-key KEY    S3 secret key                [default: flociadmin]
  --bucket BUCKET        S3 bucket name               [default: test-bucket]
  -v, --verbose          Print full response bodies
  -h, --help             Show help
```

All options can also be set via environment variables (`FLOCI_DUCK_URL`, `FLOCI_DUCK_S3_ENDPOINT`, etc.).

#### Example output

```
duck-test  →  http://localhost:3000  |  S3: http://floci:4566

══ health ══
  [PASS] /health → 200 OK

══ parquet  (S3 round-trip) ══
  [PASS] write parquet to S3
  [PASS] SELECT * from parquet
        row count: 4 (expected 4)
  [PASS] parquet filter WHERE amount > 100
  [PASS] parquet aggregate SUM/COUNT
        total=4 (expected 4), revenue=492.25 (expected 492.25)
  [PASS] parquet DESCRIBE schema

══════════════════════════════
  PASS: 6     FAIL: 0     SKIP: 0
══════════════════════════════
```

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details (or MIT if not present).

## Related Projects

- [Floci](https://github.com/floci-io/floci): The main Floci project.
