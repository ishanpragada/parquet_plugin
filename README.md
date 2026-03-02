# ha_parquet_iceberg — MariaDB Parquet/Iceberg Export Plugin

A MariaDB 11.x storage engine plugin that exports query results as Apache Iceberg tables
with Parquet data files on S3-compatible storage.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  CREATE TABLE t ENGINE=PARQUET_ICEBERG CONNECTION='s3://...'    │
│    AS SELECT * FROM source;                                     │
└──────────────────┬──────────────────────────────────────────────┘
                   │
         ┌─────────▼─────────┐
         │   ha_parquet.cc    │  Handlerton + Handler
         │  (MariaDB Plugin)  │  create() / open() / write_row() / close()
         └─────────┬──────────┘
                   │  row-by-row
         ┌─────────▼──────────┐
         │  arrow_builder.cc   │  Row → Arrow RecordBatch
         │  (type_mapping.h)   │  Bounded memory with flush threshold
         └─────────┬──────────┘
                   │  RecordBatch
         ┌─────────▼──────────┐
         │  parquet_writer.cc  │  RecordBatch → Parquet row groups
         │                     │  Local temp file staging
         └─────────┬──────────┘
                   │  .parquet files
         ┌─────────▼──────────┐
         │   s3_manager.cc     │  Atomic upload (temp key → copy → delete)
         │                     │  Multipart for large files
         └─────────┬──────────┘
                   │
         ┌─────────▼──────────┐
         │ iceberg_metadata.cc │  v2 table metadata JSON
         │  iceberg_avro.cc    │  Manifest + manifest-list (Avro)
         └─────────┬──────────┘
                   │
         ┌─────────▼──────────┐
         │      AWS S3         │  s3://bucket/warehouse/db/table/
         │                     │    ├── data/0.parquet
         │                     │    └── metadata/
         │                     │        ├── v1.metadata.json
         │                     │        ├── snap-*-manifest-list.avro
         │                     │        ├── snap-*-m-*.avro
         │                     │        └── version-hint.text
         └─────────────────────┘
```

## Prerequisites

| Dependency | Version | Notes |
|---|---|---|
| MariaDB 11.x source | 11.4+ recommended | Need headers + build tree |
| Apache Arrow C++ | 14.0+ | `libarrow-dev`, `libparquet-dev` |
| AWS SDK for C++ | 1.11+ | S3 component |
| CMake | 3.16+ | Build system |
| GCC / Clang | C++17 support | |

### Installing dependencies (Ubuntu/Debian)

```bash
# Arrow + Parquet (via Apache's APT repo)
sudo apt install -y lsb-release wget gnupg
wget https://apache.jfrog.io/artifactory/arrow/$(lsb_release --id --short | tr 'A-Z' 'a-z')/apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb
sudo apt install -y ./apache-arrow-apt-source-latest-*.deb
sudo apt update
sudo apt install -y libarrow-dev libparquet-dev

# AWS SDK C++
sudo apt install -y libaws-cpp-sdk-s3-dev
# OR build from source:
# git clone --recurse-submodules https://github.com/aws/aws-sdk-cpp
# cd aws-sdk-cpp && mkdir build && cd build
# cmake .. -DBUILD_ONLY="s3" -DCMAKE_BUILD_TYPE=Release
# make -j$(nproc) && sudo make install

# MariaDB 11.x source
git clone https://github.com/MariaDB/server.git mariadb-server
cd mariadb-server
git checkout mariadb-11.4
git submodule update --init --recursive
```

## Building

### Option A: In-tree build (recommended)

```bash
# Copy plugin into MariaDB source tree
cp -r ha_parquet_iceberg/ mariadb-server/storage/parquet_iceberg/

# Build MariaDB with the plugin
cd mariadb-server
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=RelWithDebInfo
make -j$(nproc) ha_parquet_iceberg
```

### Option B: Standalone build

```bash
cd ha_parquet_iceberg
mkdir build && cd build
cmake .. \
  -DBUILD_STANDALONE=ON \
  -DMARIADB_SOURCE_DIR=/path/to/mariadb-server \
  -DMARIADB_BUILD_DIR=/path/to/mariadb-server/build \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo
make -j$(nproc)
```

## Installation

```sql
-- From a MariaDB client:
INSTALL PLUGIN PARQUET_ICEBERG SONAME 'ha_parquet_iceberg.so';

-- Verify:
SHOW ENGINES;
-- Should show PARQUET_ICEBERG in the list
```

## Usage

### Basic export

```sql
CREATE TABLE my_export ENGINE=PARQUET_ICEBERG
  CONNECTION='s3://my-bucket/warehouse/mydb/my_table;region=us-east-1'
  AS SELECT * FROM source_table;
```

### CONNECTION string format

```
s3://BUCKET/PREFIX;key=value;key=value
```

| Parameter | Required | Default | Description |
|---|---|---|---|
| `s3://bucket/prefix` | Yes | — | S3 bucket and key prefix |
| `region` | No | `us-east-1` | AWS region |
| `endpoint` | No | — | Custom endpoint (MinIO, LocalStack) |

### Tuning parameters

```sql
-- Arrow batch flush threshold (controls memory usage)
SET GLOBAL parquet_iceberg_flush_bytes = 67108864;  -- 64 MiB

-- Parquet row group size
SET GLOBAL parquet_iceberg_row_group_size = 134217728;  -- 128 MiB

-- Max file size before splitting into a new Parquet file
SET GLOBAL parquet_iceberg_max_file_size = 536870912;  -- 512 MiB
```

### Reading the exported table

The output is a standard Iceberg v2 table. Read it with Spark, Trino, DuckDB, etc:

```sql
-- Spark
SELECT * FROM iceberg.mydb.my_table;

-- Trino
SELECT * FROM iceberg.mydb.my_table;

-- DuckDB
SELECT * FROM iceberg_scan('s3://my-bucket/warehouse/mydb/my_table/metadata/v1.metadata.json');
```

## Type mapping

| MariaDB Type | Arrow Type | Iceberg Type |
|---|---|---|
| TINYINT | Int8/UInt8 | int |
| SMALLINT | Int16/UInt16 | int |
| INT | Int32/UInt32 | int |
| BIGINT | Int64/UInt64 | long |
| FLOAT | Float32 | float |
| DOUBLE | Float64 | double |
| DECIMAL(p,s) | Decimal128(p,s) | decimal(p,s) |
| VARCHAR/CHAR | Utf8 | string |
| BLOB | LargeBinary | binary |
| TEXT | LargeUtf8 | string |
| DATE | Date32 | date |
| TIME | Time64(μs) | time |
| DATETIME/TIMESTAMP | Timestamp(μs, UTC) | timestamptz |
| JSON | Utf8 | string |
| ENUM/SET | Utf8 | string |

## Data flow (bounded memory)

1. MariaDB streams rows one at a time via `write_row()`
2. Each row is appended to Arrow ArrayBuilders (columnar accumulation)
3. When accumulated data exceeds `flush_bytes`, the builders produce a RecordBatch
4. The RecordBatch is written as a Parquet row group to a local temp file
5. When the temp file exceeds `max_file_size`, it's uploaded to S3 atomically
6. On `close()`, any remaining data is flushed, uploaded, and Iceberg metadata is committed

At no point is more than ~`flush_bytes` of row data held in memory.

## Atomicity

- **Data files**: Written to a temp S3 key first, then atomically copied to the final key
- **Iceberg metadata**: Table metadata JSON is versioned (`v1.metadata.json`, `v2.metadata.json`, etc.)
- **Failure recovery**: If the process crashes mid-export, partial data files may exist on S3 but the Iceberg metadata will not reference them — readers see a consistent view

## Design note: S3 client

The design document specifies using MariaDB's built-in S3 internals. This prototype uses
the AWS C++ SDK instead, because Iceberg metadata management requires writing to arbitrary
S3 paths (manifest files, metadata JSON) which is beyond what MariaDB's S3 engine internals
are designed for. For production, you could create an adapter that wraps MariaDB's S3 functions
if strict compliance with that requirement is needed.

## Testing

See the system design document §4 for the full test plan. Quick smoke test:

```bash
# 1. Start MariaDB with the plugin
mysqld --plugin-load-add=ha_parquet_iceberg.so

# 2. Create a source table
mysql -e "CREATE TABLE test.src (id INT, name VARCHAR(100), val DOUBLE);
          INSERT INTO test.src VALUES (1,'alice',3.14),(2,'bob',2.71),(3,NULL,NULL);"

# 3. Export to Iceberg
mysql -e "CREATE TABLE test.export ENGINE=PARQUET_ICEBERG
          CONNECTION='s3://my-bucket/warehouse/test/export;region=us-east-1'
          AS SELECT * FROM test.src;"

# 4. Verify with DuckDB
duckdb -c "SELECT * FROM iceberg_scan('s3://my-bucket/warehouse/test/export/metadata/v1.metadata.json');"
```

## File structure

```
ha_parquet_iceberg/
├── CMakeLists.txt          # Build configuration
├── README.md               # This file
└── src/
    ├── ha_parquet.h         # Handler class + handlerton declaration
    ├── ha_parquet.cc        # Plugin entry point, handler lifecycle
    ├── type_mapping.h       # MariaDB ↔ Arrow ↔ Iceberg type bridge
    ├── arrow_builder.h/cc   # Row-to-columnar accumulator
    ├── parquet_writer.h/cc  # Arrow RecordBatch → Parquet file
    ├── s3_manager.h/cc      # S3 upload (simple + multipart + atomic)
    ├── iceberg_metadata.h/cc # Table metadata JSON + snapshot management
    └── iceberg_avro.h/cc    # Minimal Avro writer for manifest files
```

<!-- [PR#42]: diagram added post-stabilization; references concrete file names from final implementation -->
