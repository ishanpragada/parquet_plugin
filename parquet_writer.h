#pragma once
// parquet_writer.h — Writes Arrow RecordBatches to Parquet files
//
// Supports incremental row-group flushing: each call to WriteRecordBatch()
// appends a new row group to the file.  Finish() finalises the footer.
//
// The writer always writes to a LOCAL temp file first; the caller is
// responsible for uploading the finished file to S3 (via S3Manager).

#include <arrow/api.h>
#include <parquet/arrow/writer.h>

#include <cstdint>
#include <memory>
#include <string>

namespace parquet_iceberg {

struct ParquetWriterConfig {
    // Row-group size target (bytes).  Arrow's Parquet writer will try
    // to keep each row group near this size.
    int64_t row_group_size = 128 * 1024 * 1024;  // 128 MiB

    // Compression codec for data pages.
    parquet::Compression::type compression = parquet::Compression::SNAPPY;

    // Parquet data page size.
    int64_t data_page_size = 1024 * 1024;  // 1 MiB

    // Parquet version.
    parquet::ParquetVersion::type version = parquet::ParquetVersion::PARQUET_2_6;
};

class ParquetWriter {
public:
    ParquetWriter(std::shared_ptr<arrow::Schema> schema,
                  const std::string &local_path,
                  const ParquetWriterConfig &cfg = {});

    ~ParquetWriter();

    // Open the file for writing.  Must be called before WriteRecordBatch.
    arrow::Status Open();

    // Write one RecordBatch as a new row group.
    arrow::Status WriteRecordBatch(const std::shared_ptr<arrow::RecordBatch> &batch);

    // Finalise (write footer, close file).
    arrow::Status Finish();

    // Total rows written so far.
    int64_t total_rows() const { return total_rows_; }

    // Number of row groups written.
    int     row_groups() const { return row_groups_; }

    // Path to the local file.
    const std::string &local_path() const { return local_path_; }

private:
    std::shared_ptr<arrow::Schema> schema_;
    std::string local_path_;
    ParquetWriterConfig cfg_;

    std::shared_ptr<arrow::io::FileOutputStream> sink_;
    std::unique_ptr<parquet::arrow::FileWriter>  writer_;

    int64_t total_rows_  = 0;
    int     row_groups_  = 0;
};

}  // namespace parquet_iceberg

// [PR#12]: ExtractStats reopens file with parquet::ParquetFileReader to pull col-level min/max/null-count post-write
