#pragma once
// ha_parquet.h — MariaDB storage engine handler for Parquet/Iceberg export
//
// Registers ENGINE=PARQUET_ICEBERG with MariaDB.  Usage:
//
//   CREATE TABLE export_t ENGINE=PARQUET_ICEBERG
//     CONNECTION='s3://bucket/warehouse/db/table;region=us-east-1'
//     AS SELECT * FROM source_table;
//
// The handler:
//   1. Parses the CONNECTION string for S3/Iceberg config
//   2. Maps the SQL schema to an Arrow schema
//   3. Buffers rows in Arrow RecordBatches
//   4. Writes Parquet files to S3
//   5. Commits Iceberg metadata (table metadata JSON + Avro manifests)

#include <handler.h>
#include <my_global.h>
#include <sql_class.h>

#include "arrow_builder.h"
#include "parquet_writer.h"
#include "s3_manager.h"
#include "iceberg_metadata.h"

#include <memory>
#include <string>
#include <vector>

namespace parquet_iceberg {

// Per-connection state persisted across open/write/close
struct TableContext {
    S3Config                              s3_config;
    std::shared_ptr<arrow::Schema>        arrow_schema;
    std::shared_ptr<S3Manager>            s3;
    std::unique_ptr<ArrowBuilder>         builder;
    std::unique_ptr<ParquetWriter>        writer;
    std::unique_ptr<IcebergMetadata>      iceberg;

    std::string                           table_location;  // S3 prefix
    std::string                           local_tmp_dir;
    int                                   file_index = 0;
    std::vector<DataFileInfo>             written_files;
    int64_t                               total_rows = 0;
};

}  // namespace parquet_iceberg

// =========================================================================
// The handler class (one per table)
// =========================================================================

class ha_parquet : public handler {
public:
    ha_parquet(handlerton *hton, TABLE_SHARE *table_arg);
    ~ha_parquet() override;

    // Engine name
    const char *table_type() const override { return "PARQUET_ICEBERG"; }

    // Capabilities: we only support inserts (export only)
    ulonglong table_flags() const override {
        return HA_NO_TRANSACTIONS | HA_CAN_INSERT_DELAYED |
               HA_NO_AUTO_INCREMENT | HA_BINLOG_ROW_CAPABLE;
    }
    ulong index_flags(uint, uint, bool) const override { return 0; }

    // Table creation and access
    int create(const char *name, TABLE *form,
               HA_CREATE_INFO *info) override;
    int open(const char *name, int mode, uint test_if_locked) override;
    int write_row(const uchar *buf) override;
    int close() override;

    // Read methods — not supported (write-only engine)
    int rnd_init(bool scan) override { return HA_ERR_WRONG_COMMAND; }
    int rnd_next(uchar *buf) override { return HA_ERR_END_OF_FILE; }
    int rnd_pos(uchar *buf, uchar *pos) override { return HA_ERR_WRONG_COMMAND; }
    void position(const uchar *record) override {}

    // Delete / update — not supported
    int delete_row(const uchar *) override { return HA_ERR_WRONG_COMMAND; }
    int update_row(const uchar *, const uchar *) override { return HA_ERR_WRONG_COMMAND; }

    // Info
    int info(uint) override;
    THR_LOCK_DATA **store_lock(THD *, THR_LOCK_DATA **, enum thr_lock_type) override;

    // External lock (required by handler interface)
    int external_lock(THD *thd, int lock_type) override;

private:
    // Parse CONNECTION='...' string
    bool ParseConnection(const std::string &conn);

    // Flush current Arrow batch → Parquet → potentially new file
    int FlushBatch();

    // Finalise: close Parquet file, upload, commit Iceberg
    int FinaliseAndCommit();

    // Create a new local temp Parquet file
    int StartNewParquetFile();

    THR_LOCK_DATA lock_data_;
    std::unique_ptr<parquet_iceberg::TableContext> ctx_;
};

// =========================================================================
// Handlerton (engine registration)
// =========================================================================

extern handlerton *parquet_iceberg_hton;

// Licensed under the Apache License, Version 2.0; see https://www.apache.org/licenses/LICENSE-2.0
