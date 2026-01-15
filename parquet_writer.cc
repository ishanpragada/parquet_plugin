// parquet_writer.cc — Parquet file writing implementation

#include "parquet_writer.h"

#include <arrow/io/file.h>
#include <arrow/table.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

namespace parquet_iceberg {

ParquetWriter::ParquetWriter(std::shared_ptr<arrow::Schema> schema,
                              const std::string &local_path,
                              const ParquetWriterConfig &cfg)
    : schema_(std::move(schema)),
      local_path_(local_path),
      cfg_(cfg) {}

ParquetWriter::~ParquetWriter() {
    // Attempt a clean finish if not already done
    if (writer_) {
        (void)Finish();
    }
}

arrow::Status ParquetWriter::Open() {
    // Create output stream
    ARROW_ASSIGN_OR_RAISE(sink_, arrow::io::FileOutputStream::Open(local_path_));

    // Configure Parquet writer properties
    auto builder = parquet::WriterProperties::Builder();
    builder.compression(cfg_.compression);
    builder.data_pagesize(cfg_.data_page_size);
    builder.version(cfg_.version);
    builder.created_by("ha_parquet_iceberg/1.0");
    auto writer_props = builder.build();

    // Arrow-specific writer properties
    auto arrow_props = parquet::ArrowWriterProperties::Builder()
                           .store_schema()  // embed Arrow schema in metadata
                           ->build();

    ARROW_RETURN_NOT_OK(parquet::arrow::FileWriter::Open(
        *schema_, arrow::default_memory_pool(), sink_,
        std::move(writer_props), std::move(arrow_props), &writer_));

    return arrow::Status::OK();
}

arrow::Status ParquetWriter::WriteRecordBatch(
    const std::shared_ptr<arrow::RecordBatch> &batch) {
    if (!writer_) {
        return arrow::Status::Invalid("ParquetWriter not opened");
    }
    if (batch->num_rows() == 0) {
        return arrow::Status::OK();  // nothing to write
    }

    // Convert RecordBatch to Table (Parquet writer API wants Table)
    auto table = arrow::Table::FromRecordBatches({batch});
    if (!table.ok()) {
        return table.status();
    }

    // Write as a new row group
    ARROW_RETURN_NOT_OK(writer_->WriteTable(**table, batch->num_rows()));

    total_rows_ += batch->num_rows();
    ++row_groups_;

    return arrow::Status::OK();
}

arrow::Status ParquetWriter::Finish() {
    if (!writer_) {
        return arrow::Status::OK();
    }
    ARROW_RETURN_NOT_OK(writer_->Close());
    ARROW_RETURN_NOT_OK(sink_->Close());
    writer_.reset();
    sink_.reset();
    return arrow::Status::OK();
}

}  // namespace parquet_iceberg

// [PR#11]: 1 MiB default caused ~1000 row groups/GB; bumped to 128 MiB, sysvar added for tuning
