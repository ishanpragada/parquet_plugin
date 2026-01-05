#pragma once
// arrow_builder.h — Incremental row-to-columnar conversion
//
// Accepts MariaDB rows one at a time and accumulates them in Arrow
// ArrayBuilders.  When the accumulated data exceeds a configurable
// memory threshold (or when explicitly flushed) it emits an Arrow
// RecordBatch that is ready for the Parquet writer.

#include <arrow/api.h>
#include <arrow/builder.h>
#include <mysql/plugin.h>
#include <field.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace parquet_iceberg {

class ArrowBuilder {
public:
    // `schema`         – Arrow schema (from type_mapping.h)
    // `flush_bytes`    – approximate memory threshold that triggers a flush
    ArrowBuilder(std::shared_ptr<arrow::Schema> schema,
                 int64_t flush_bytes = 64 * 1024 * 1024);

    ~ArrowBuilder() = default;

    // Append one MariaDB row.  `table` is used to read field values.
    // Returns the running byte estimate after the append.
    arrow::Status AppendRow(TABLE *table, const uchar *buf);

    // True when accumulated bytes >= flush_bytes.
    bool ShouldFlush() const;

    // Materialise all buffered rows into a RecordBatch and reset builders.
    arrow::Result<std::shared_ptr<arrow::RecordBatch>> Flush();

    // Number of rows currently buffered.
    int64_t buffered_rows() const { return rows_buffered_; }

    // Approximate bytes currently buffered.
    int64_t buffered_bytes() const { return bytes_estimate_; }

private:
    // Append a single field value to its corresponding builder.
    arrow::Status AppendField(Field *field, int col_idx);

    std::shared_ptr<arrow::Schema>                   schema_;
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> builders_;
    int64_t flush_bytes_;
    int64_t rows_buffered_ = 0;
    int64_t bytes_estimate_ = 0;
};

}  // namespace parquet_iceberg
