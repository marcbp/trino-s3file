<img src="assets/trino-s3file-horizontal.png" alt="Trino s3file — S3 file connector" width="525">

[![Tests](https://github.com/marcbp/trino-s3file/actions/workflows/tests.yml/badge.svg)](https://github.com/marcbp/trino-s3file/actions/workflows/tests.yml)
[![Trino 484](https://img.shields.io/badge/Trino-484-DD00A1)](https://trino.io/docs/484/)

A Trino connector for ad-hoc exploration, validation, or lightweight ingestion of JSON, Parquet, Avro, XML, CSV and TXT files on S3:

- **Schema on read**: infer columns or explicitly declare their names and SQL types.
- **Parameterized table functions**: pass parsing tweaks per query without redeploying.
- **Distributed processing**: workers stream byte ranges concurrently so oversized files stay readable.
- **Compressed reads**: stream compressed files and distribute multi-file reads across workers.
- **Multi-file reads**: query files across partitioned S3 prefixes using glob patterns.
- **JSON projection pushdown**: scans parse only the required JSON fields.
- **Request-scoped S3 clients**: each user query gets its own S3 client per worker, with interceptor-based customization and reuse across all splits.
- **Snapshot safety**: object versions or ETags are pinned to avoid mixing data when objects change mid-scan.
- **Fault tolerant execution**: compatible with Trino's task-retry mode.
- **Bucket and object listing**: explore S3 buckets and prefixes directly from SQL.

## Load JSON files

```sql
SELECT *
FROM TABLE(
    s3file.json.load(
        path => 's3://mybucket/data.jsonl',
        sample_rows => 100
    )
);
```

- `path` (required): exact S3 path or glob selecting newline-delimited JSON (NDJSON) files.
- `encoding` (optional, default `'UTF-8'`): override the charset used when decoding the object.
- `split_size` (optional, default connector value `'32MB'`): target split size for distributed reads.
- `sample_rows` (optional, default `100`): number of non-empty JSON rows used to infer the schema. Fields are merged across these rows, so columns that appear later in the sample are still detected.
- Use [`columns => DESCRIPTOR(...)`](#declare-an-explicit-schema) to declare the complete schema when fields may be absent from the sample or require specific types.

Fields are inferred from the first `sample_rows` JSON objects: booleans map to `boolean`, integral numbers to `bigint`, floating numbers to `double`, nested objects/arrays stay as JSON text (`varchar`), and other values remain `varchar`. When a field appears with different numeric shapes in the sample, the type is widened to `double`; otherwise incompatible mixes fall back to `varchar`.

**Example input** (`docker/examples/data.jsonl`)

```json
{"id":1,"firstname":"André","lastname":"Merlaux","age":25,"status":"active"}
{"id":2,"firstname":"Roger","lastname":"Moulinier","age":46,"status":"active"}
{"id":3,"firstname":"Jacky","lastname":"Jacquard","age":44,"status":"active"}
{"id":4,"firstname":"Jean-René","lastname":"Calot","age":47,"status":"active"}
{"id":5,"firstname":"Georges","lastname":"Préjean","nickname":"Moïse","age":67,"status":"inactive"}
```

**Query output**

| id | firstname | lastname | age | status | nickname |
|----|-----------|----------|-----|--------|----------|
| 1 | André | Merlaux | 25 | active | null |
| 2 | Roger | Moulinier | 46 | active | null |
| 3 | Jacky | Jacquard | 44 | active | null |
| 4 | Jean-René | Calot | 47 | active | null |
| 5 | Georges | Préjean | 67 | inactive | Moïse |

## Load Parquet files

```sql
SELECT *
FROM TABLE(
    s3file.parquet.load(
        path => 's3://mybucket/data.parquet'
    )
);
```

- `path` (required): exact S3 path or glob selecting Parquet files.
- `split_size` (optional, default connector value `'32MB'`): target split size for distributed reads.

The file footer supplies the schema. Parquet supports internal compression such as Snappy, Gzip and Zstd.

Most Parquet types map naturally to Trino types.

- Unsigned integers (8, 16, 32 and 64 bits) map to `SMALLINT`, `INTEGER`, `BIGINT` and `DECIMAL(20,0)`, respectively.
- UTC-adjusted timestamps map to `TIMESTAMP WITH TIME ZONE`, local timestamps to `TIMESTAMP`, and legacy `INT96` to `TIMESTAMP(9)`.
- Enums map to `VARCHAR` and `FLOAT16` to `REAL`.
- BSON, intervals, geometry and geography retain their encoded bytes as `VARBINARY`.

Unsupported fields such as shredded variants or decimals wider than 38 digits appear as `VARBINARY` during planning.
Selecting one raises an error. Select supported columns explicitly or use `count(*)` to skip those fields.

Workers read the projected columns and use filter statistics to skip row groups. An unfiltered `count(*)` uses footer metadata.
Each row group belongs to the split containing its start.

## Load Avro files

```sql
SELECT *
FROM TABLE(
    s3file.avro.load(
        path => 's3://mybucket/events.avro'
    )
);
```

- `path` (required): exact S3 path or glob selecting Avro Object Container Files with a record schema.
- `split_size` (optional, default connector value `'32MB'`): target split size for distributed reads. Synchronization markers keep each block on one split.

The file header supplies the schema. Supported block codecs are null (uncompressed), Deflate, Snappy, Bzip2, XZ and Zstandard.

Most Avro types map naturally to Trino types.

- Enums map to `VARCHAR`. Unannotated `bytes` and `fixed` fields map to `VARBINARY`.
- `timestamp-millis` and `timestamp-micros` map to `TIMESTAMP(3)` and `TIMESTAMP(6)` without time zone.
- Unions with one non-null branch use that branch's type. For multiple non-null branches, the connector returns a tagged `ROW`. For example, `["null", "string", "long"]` maps to `ROW(tag TINYINT, field0 VARCHAR, field1 BIGINT)`. The tag counts non-null branches from zero. A null branch returns SQL `NULL`.

Recursive schemas and raw Avro messages without a container header are unsupported.

## Load XML files

```sql
SELECT *
FROM TABLE(
    s3file.xml.load(
        path => 's3://mybucket/data*.xml',
        row_element => 'employee', -- element treated as one row
        empty_as_null => true,  -- convert empty strings to NULL when set to true
        encoding => 'UTF-8'
    )
);
```

- `path` (required): exact S3 path or glob selecting XML documents.
- `row_element` (optional, default `'row'`): element name that represents one logical row; only direct children of that element become columns.
- `include_text` (optional, default `false`): expose mixed-content text (outside child elements) as an extra column named `text`.
- `empty_as_null` (optional, default `false`): convert empty attribute/element values to `NULL`.
- `encoding` (optional, default `'UTF-8'`): character set for decoding the file.

Attributes are automatically projected as columns prefixed with `@`, while first-level child elements become `VARCHAR` columns. Nested structures are not flattened; compute additional parsing in SQL as needed.

`include_text` is useful for XML elements that interleave literal text with child nodes. For example, the snippet `<entry status="new">Reminder<message>Hello</message></entry>` yields columns `@status = 'new'`, `message = 'Hello'`, and, when `include_text => true`, `text = 'Reminder'`.

`xml.load` currently processes one object as a single split. This is an intentional product limitation: unlike the line-oriented `txt`, `csv`, and `json` readers, XML parsing is not range-splittable here. Large XML objects therefore run on a single worker split, with lower parallelism and a stronger need to size memory and query timeouts accordingly.

**Example input** (`docker/examples/data.xml`)

```xml
<employees>
  <employee id="1">
    <firstname>André</firstname>
    <lastname>Merlaux</lastname>
    <age>25</age>
    <status>active</status>
  </employee>
  <employee id="2">
    <firstname>Roger</firstname>
    <lastname>Moulinier</lastname>
    <age>46</age>
    <status>active</status>
  </employee>
  <employee id="3">
    <firstname>Jacky</firstname>
    <lastname>Jacquard</lastname>
    <age>44</age>
    <status>active</status>
  </employee>
  <employee id="4">
    <firstname>Jean-René</firstname>
    <lastname>Calot</lastname>
    <age>47</age>
    <status>active</status>
  </employee>
  <employee id="5">
    <firstname>Georges</firstname>
    <lastname>Préjean</lastname>
    <nickname>Moïse</nickname>
    <age>67</age>
    <status>inactive</status>
  </employee>
</employees>
```

**Query output**

| @id | firstname  | lastname  | age | status   | nickname |
|-----|------------|-----------|-----|----------|----------|
| 1   | André      | Merlaux   | 25  | active   | NULL     |
| 2   | Roger      | Moulinier | 46  | active   | NULL     |
| 3   | Jacky      | Jacquard  | 44  | active   | NULL     |
| 4   | Jean-René  | Calot     | 47  | active   | NULL     |
| 5   | Georges    | Préjean   | 67  | inactive | Moïse    |

## Load CSV files

```sql
SELECT *
FROM TABLE(
    s3file.csv.load(
        path => 's3://mybucket/data*.csv',
        delimiter => ';',
        header => true,        -- set to false when the CSV has no header row
        multiline => false,    -- set to true for quoted fields containing line breaks
        encoding => 'UTF-8'      -- override when the file is not UTF-8
    )
);
```

- `path` (required): exact S3 path or glob selecting CSV files.
- `delimiter` (optional, default `';'`): single character separator. Set `delimiter => 'auto'` to count unquoted separators in the first record (up to 64 Ki characters). Ties favor semicolon, comma, tab and pipe in that order. The same separator applies to all selected files.
- `header` (optional, default `true`): when `false`, the first row is treated as data and column names default to `column_1`, `column_2`, …
- `multiline` (optional, default `false`): allow quoted fields to contain line breaks. Multiline CSV uses one whole-file split because arbitrary byte offsets are not reliable CSV record boundaries.
- `encoding` (optional, default `'UTF-8'`): character set for decoding the file.
- `split_size` (optional, default connector value `'32MB'`): target split size for distributed reads.

With `multiline => true`, an unclosed quoted field consumes the rest of the file as one invalid record. [`on_error`](#handle-row-errors) controls how that record is handled.

**Example input** (`docker/examples/data.csv`)

```csv
id;firstname;lastname;nickname;age;status
1;André;Merlaux;;25;active
2;Roger;Moulinier;;46;active
3;Jacky;Jacquard;;44;active
4;Jean-René;Calot;;47;active
5;Georges;Préjean;Moïse;67;inactive
```

**Query output**

| id | firstname  | lastname  | nickname | age | status   |
|----|------------|-----------|----------|-----|----------|
| 1  | André      | Merlaux   |          | 25  | active   |
| 2  | Roger      | Moulinier |          | 46  | active   |
| 3  | Jacky      | Jacquard  |          | 44  | active   |
| 4  | Jean-René  | Calot     |          | 47  | active   |
| 5  | Georges    | Préjean   | Moïse    | 67  | inactive |

## Load TXT files

```sql
WITH parsed AS (
    SELECT split_to_map(line, ' ', '=') AS fields
    FROM TABLE(
        s3file.txt.load(
            path => 's3://mybucket/data*.txt',
            record_delimiter => '\n',  -- override with '\r\n' or any custom separator
            encoding => 'UTF-8'  -- override when the file is not UTF-8
        )
    )
)
SELECT
    CAST(element_at(fields, 'id') AS bigint) AS id,
    element_at(fields, 'firstname') AS firstname,
    UPPER(element_at(fields, 'lastname')) AS lastname,
    CAST(element_at(fields, 'age') AS bigint) AS age,
    element_at(fields, 'nickname') AS nickname,
    element_at(fields, 'status') AS status
FROM parsed;
```

- `path` (required): exact S3 path or glob selecting text files.
- `record_delimiter` (optional, default `'\n'`): string separator used to split the file into rows.
- `encoding` (optional, default `'UTF-8'`): character set for decoding the file.
- `split_size` (optional, default connector value `'32MB'`): target split size for distributed reads.

The function yields a `VARCHAR` column named `line` containing each record, plus `_path` by default for glob selections. Row order is not guaranteed. Use Trino SQL functions to split and cast the line into structured columns when needed.

**Example input** (`docker/examples/data.txt`)

```text
id=1 firstname=André lastname=Merlaux age=25 status=active
id=2 firstname=Roger lastname=Moulinier age=46 status=active
id=3 firstname=Jacky lastname=Jacquard age=44 status=active
id=4 firstname=Jean-René lastname=Calot age=47 status=active
id=5 firstname=Georges lastname=Préjean nickname=Moïse age=67 status=inactive
```

**Query output**

| id | firstname | lastname | age | nickname | status |
|----|-----------|----------|-----|----------|--------|
| 1 | André | MERLAUX | 25 | null | active |
| 2 | Roger | MOULINIER | 46 | null | active |
| 3 | Jacky | JACQUARD | 44 | null | active |
| 4 | Jean-René | CALOT | 47 | null | active |
| 5 | Georges | PRÉJEAN | 67 | Moïse | inactive |

## List S3 buckets

```sql
SELECT *
FROM TABLE(s3file.list.buckets())
```

The function returns buckets visible to the configured S3 credentials. `creation_date` may be `NULL` for some S3-compatible backends.

**Example output**

| path | bucket | creation_date |
|------|--------|---------------|
| s3://mybucket | mybucket | NULL |

## List S3 objects

```sql
SELECT *
FROM TABLE(
    s3file.list.objects(
        path => 's3://mybucket'
    )
);
```

- `path` (required): S3 bucket, key prefix or glob pattern. Set `glob => false` for a literal prefix.
- `mode` (optional, default `'recursive'`): `'recursive'` lists all descendants, `'objects'` lists direct objects, and `'directory'` also includes direct subfolders.

The function handles S3 pagination internally and returns a row per object or prefix. Use SQL `LIMIT` to cap the result set shown to the user.

**Example output**

| path | bucket | key | name | parent | size | last_modified | etag | type |
|------|--------|-----|------|--------|------|---------------|------|------|
| s3://mybucket/data.csv | mybucket | data.csv | data.csv |  | 128 | NULL | "csv-etag" | object |
| s3://mybucket/data.jsonl | mybucket | data.jsonl | data.jsonl |  | 214 | NULL | "jsonl-etag" | object |
| s3://mybucket/data.txt | mybucket | data.txt | data.txt |  | 176 | NULL | "txt-etag" | object |
| s3://mybucket/data.xml | mybucket | data.xml | data.xml |  | 302 | NULL | "xml-etag" | object |

## Declare an explicit schema

Pass `columns => DESCRIPTOR(...)` to `csv.load`, `json.load` or `xml.load` to skip schema sampling.
The connector still resolves S3 metadata. The same schema applies to every matching file, even when all files are empty.

```sql
SELECT id, firstname, age + 1 AS next_age
FROM TABLE(s3file.json.load(
    path => 's3://mybucket/data.jsonl',
    columns => DESCRIPTOR(id BIGINT, firstname VARCHAR, age INTEGER)
));
```

- CSV maps fields by position. Declare every field in file order. With `header => true`, the reader checks the header width and skips it. The descriptor supplies the names.
- JSON and XML match names case-insensitively. Missing fields become `NULL` and undeclared fields are ignored.
- XML uses `"@id"` for an attribute, `id` for a child element and `text` for direct text when `include_text => true`.

Each name must be unique and have a type. Supported types are `VARCHAR` (including bounded lengths), `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `DOUBLE`, `DECIMAL(p,s)`, `DATE`, `TIMESTAMP(p)` (0–9) and `UUID`.
Use ISO dates and timestamps without a time zone, such as `2026-03-01 12:34:56.123`. Invalid conversions follow `on_error`.

## Handle row errors

CSV, JSON and XML accept `on_error` with three modes.

| Mode | Result |
| --- | --- |
| `fail` (default) | Stop at the first invalid record. |
| `skip` | Discard invalid records and continue. |
| `capture` | Return invalid records with all data columns set to `NULL`, preserve the source path when enabled and add a structured diagnostic in the `ROW` column `_error`. Valid records have `_error IS NULL`. |

```sql
SELECT _path, _error.raw AS rejected_record, _error
FROM TABLE(s3file.csv.load(
    path => 's3://mybucket/orders/*.csv',
    columns => DESCRIPTOR(id BIGINT, amount DECIMAL(12,2)),
    on_error => 'capture'
))
WHERE _error IS NOT NULL;
```

`_error` contains `code`, `column_name`, `message` and `raw`. S3 read failures, invalid headers and malformed XML documents stop the query in every mode. If no usable record is available for schema inference, provide `columns` to capture rejected data rows.

## Read multiple files

All `load` functions accept JDK glob patterns in `path`, using Unix paths (the bucket must be literal):

```sql
SELECT _path, id
FROM TABLE(s3file.json.load(path => 's3://mybucket/events/**/*.jsonl'));
```

- `*` and `?` match within one path segment; `**` crosses `/`. Use `events/**/*.jsonl` to include both direct children and subfolders. Classes (`[a-z]`), alternatives (`{csv,txt}`), and backslash escapes are supported; nested alternatives are not. Keys are matched verbatim, preserving consecutive `/`.
- Set `glob => false` (default `true`) to read one exact S3 key, preserving special characters and backslashes without escaping.
- `_path` contains the source S3 path. Rename it with `path_column => 'source_file'` or disable it with `path_column => ''`.
- For text formats without an explicit schema, one schema is inferred from the first usable file in key order, skipping empty files, then applied to all files without merging. Missing JSON/XML fields become NULL. Incompatible rows follow `on_error`.
- For Parquet, the first file supplies the schema. All matching files must have the same column names, order and mapped SQL types.
- For Avro, the first file in key order supplies the reader schema. Avro resolves projected fields by name, applies compatible type promotions and uses reader defaults for missing fields. Extra fields are ignored.
- Selection defaults to at most 10,000 files, configurable with the catalog property `s3.max-glob-files`; no matches fail the query. Each file retains its own splits, with one split per file for XML and multiline CSV.

The listing is not transactional: concurrent additions or deletions can affect the selection, and changes to selected objects can fail the query.

## Compressed files

Text formats (CSV, JSON, TXT and XML) support `compression => 'auto'` (default), `'none'`, or an explicit codec:

| Codec | Extensions |
|---|---|
| `gzip` | `.gz`, `.gzip` |
| `bzip2` | `.bz2`, `.bzip2` |
| `zstd` | `.zst`, `.zstd` |
| `lz4-framed` | `.lz4` |
| `snappy-framed` | `.sz`, `.snappy` |

Auto selects the codec by extension for each file; a glob can mix codecs and uncompressed files. Set a codec explicitly for extensionless files, or `none` to disable decompression.

## Parallelism Limits

The connector can process `txt`, `csv`, and `json` files in parallel by splitting the object into byte ranges. This works best when records are much smaller than the configured split size.

Splits read far enough past their primary byte boundary to finish the current logical record, so records larger than `split_size` remain complete. CSV with `multiline => true` intentionally uses one whole-file split; uncompressed CSV without quoted line breaks, JSON, and TXT remain range-splittable.

## Quickstart

### Connector Configuration

Set the connector-wide split size default in the catalog properties:

```properties
connector.name=s3file
s3.default-split-size-mb=32
s3.max-glob-files=10000
s3.page-batch-size=1024
s3.page-target-size-mb=8
s3.max-connections-per-worker=10
s3.connection-acquisition-timeout-s=60
```

`split_size` on `txt.load`, `csv.load`, `json.load`, `parquet.load` and `avro.load` overrides this value per query. `xml.load` still reads whole files and does not parallelize a single object across workers.

`s3.page-batch-size` controls the maximum initial row capacity of output pages. `s3.page-target-size-mb` limits the bytes scanned before returning a page; larger values reduce page overhead but increase per-driver memory and cancellation latency. If omitted, they default to `1024` rows and `8` MiB. `s3.max-connections-per-worker` controls the S3 client connection pool size per worker. Increase it when concurrent splits start waiting for an available connection. `s3.connection-acquisition-timeout-s` sets how long the client waits for a free connection before failing the request. If omitted, the connector uses `5` connections per worker and a `5` minute acquisition timeout.

### Build and Run

```bash
docker compose up --build
```

### Run Tests 

```bash
docker compose run --rm tests mvn test
```

Run the SQL integration suite against the local Trino and SeaweedFS stack:

The integration tests accept these parameters:

| Parameter | Env var | Default |
| --- | --- | --- |
| `trino.base-url` | `TRINO_BASE_URL` | `http://trino-coordinator:8080` |
| `s3.endpoint` | `S3_ENDPOINT` | `http://seaweedfs:9000` |

The defaults are tuned for the Docker Compose stack used below. Override them if you run the suite against another environment.

```bash
docker compose up -d --build seaweedfs trino-coordinator trino-worker
docker compose run --rm tests mvn -B -DskipUnitTests=true -Pintegration-tests verify
```

### Connect with CLI

Use the Trino CLI bundled in the container:

```bash
docker compose exec -it trino-coordinator trino --server http://localhost:8080
```

Once connected you can run the examples below.

### Seed Sample Files

Populate SeaweedFS with demo data after the containers are up:

```bash
# SeaweedFS credentials from docker-compose.yml
export AWS_ACCESS_KEY_ID=s3file
export AWS_SECRET_ACCESS_KEY=s3file123
export AWS_DEFAULT_REGION=us-east-1

# create a bucket for the demo data
aws --endpoint-url http://localhost:9000 s3 mb s3://mybucket

# upload sample CSV (used by csv.load example)
aws --endpoint-url http://localhost:9000 s3 cp docker/examples/data.csv s3://mybucket/data.csv

# upload sample JSON stream (used by json.load example)
aws --endpoint-url http://localhost:9000 s3 cp docker/examples/data.jsonl s3://mybucket/data.jsonl

# upload sample text file (used by txt.load example)
aws --endpoint-url http://localhost:9000 s3 cp docker/examples/data.txt s3://mybucket/data.txt

# upload a simple XML document (used by xml.load example)
aws --endpoint-url http://localhost:9000 s3 cp docker/examples/data.xml s3://mybucket/data.xml
```

## License

Distributed under the Apache License 2.0.
