#pragma once
// iceberg_metadata.h — Pure-C++ Iceberg table metadata management
//
// Creates and maintains Iceberg v2 table metadata including:
//   - Table metadata JSON (schemas, snapshots, properties)
//   - Manifest list files (Avro)
//   - Manifest files (Avro)
//
// All files are uploaded to S3 via the S3Manager.

#include "s3_manager.h"
#include "iceberg_avro.h"

#include <arrow/api.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace parquet_iceberg {

// Describes one Parquet data file that was written
struct DataFileInfo {
    std::string file_path;       // full S3 URI
    std::string file_format;     // "PARQUET"
    int64_t     record_count;
    int64_t     file_size_bytes;
};

class IcebergMetadata {
public:
    // `table_location` is the S3 prefix: s3://bucket/warehouse/db/table
    // `schema`         is the Arrow schema
    IcebergMetadata(const std::string &table_location,
                     std::shared_ptr<arrow::Schema> schema,
                     std::shared_ptr<S3Manager> s3);

    ~IcebergMetadata() = default;

    // Load existing table metadata from S3 for snapshot chaining.
    // Returns false if no existing table is found (first write).
    bool LoadExistingMetadata();

    // Write a new snapshot that adds the given data files.
    // This creates manifest, manifest-list, and metadata JSON files
    // and uploads them all to S3.
    bool CommitSnapshot(const std::vector<DataFileInfo> &data_files);

    // Get the table UUID
    const std::string &table_uuid() const { return table_uuid_; }

    // Current metadata file path (S3 key)
    const std::string &current_metadata_key() const { return current_metadata_key_; }

private:
    // Generate the Iceberg schema JSON fragment
    std::string BuildSchemaJson() const;

    // Build and upload a manifest file, returns the S3 key
    std::string WriteManifest(int64_t snapshot_id, int64_t seq_num,
                               const std::vector<DataFileInfo> &files);

    // Build and upload a manifest-list file, returns the S3 key
    std::string WriteManifestList(int64_t snapshot_id, int64_t seq_num,
                                   const std::string &manifest_path,
                                   int64_t manifest_length,
                                   int32_t num_files,
                                   int64_t total_rows);

    // Build and upload the table metadata JSON
    bool WriteTableMetadata(int64_t snapshot_id, int64_t seq_num,
                             const std::string &manifest_list_path,
                             int64_t total_rows);

    // Generate a UUID string
    static std::string GenerateUUID();

    // Get current timestamp in milliseconds
    static int64_t NowMillis();

    std::string table_location_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<S3Manager> s3_;

    std::string table_uuid_;
    int         metadata_version_  = 0;
    int64_t     last_snapshot_id_  = -1;   // -1 = no parent (first snapshot)
    int64_t     last_seq_number_   = 0;
    std::string current_metadata_key_;

    // Accumulated snapshot history
    struct SnapshotInfo {
        int64_t     snapshot_id;
        int64_t     sequence_number;
        int64_t     timestamp_ms;
        std::string manifest_list_path;
    };
    std::vector<SnapshotInfo> snapshots_;
};

}  // namespace parquet_iceberg
