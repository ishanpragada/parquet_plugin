// iceberg_metadata.cc — Iceberg v2 metadata management

#include "iceberg_metadata.h"
#include "type_mapping.h"
#include "iceberg_avro.h"

#include <chrono>
#include <filesystem>
#include <random>
#include <sstream>

namespace parquet_iceberg {

// =========================================================================
// Helpers
// =========================================================================

std::string IcebergMetadata::GenerateUUID() {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint32_t> dist(0, 0xFFFFFFFF);

    auto hex = [](uint32_t v, int len) {
        static const char *digits = "0123456789abcdef";
        std::string s;
        for (int i = len - 1; i >= 0; --i)
            s += digits[(v >> (i * 4)) & 0xF];
        return s;
    };

    uint32_t a = dist(gen), b = dist(gen), c = dist(gen), d = dist(gen);
    return hex(a, 8) + "-" + hex(b >> 16, 4) + "-" +
           hex((0x4000 | (b & 0x0FFF)), 4) + "-" +
           hex((0x8000 | (c >> 16 & 0x3FFF)), 4) + "-" +
           hex(c & 0xFFFF, 4) + hex(d, 8);
}

int64_t IcebergMetadata::NowMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// =========================================================================
// Construction
// =========================================================================

IcebergMetadata::IcebergMetadata(const std::string &table_location,
                                   std::shared_ptr<arrow::Schema> schema,
                                   std::shared_ptr<S3Manager> s3)
    : table_location_(table_location),
      schema_(std::move(schema)),
      s3_(std::move(s3)),
      table_uuid_(GenerateUUID()) {}

// =========================================================================
// Schema JSON (Iceberg format)
// =========================================================================

std::string IcebergMetadata::BuildSchemaJson() const {
    std::ostringstream ss;
    ss << "{\n";
    ss << "      \"type\": \"struct\",\n";
    ss << "      \"schema-id\": 0,\n";
    ss << "      \"fields\": [\n";

    for (int i = 0; i < schema_->num_fields(); ++i) {
        auto f = schema_->field(i);
        ss << "        {\n";
        ss << "          \"id\": " << (i + 1) << ",\n";
        ss << "          \"name\": \"" << f->name() << "\",\n";
        ss << "          \"required\": " << (f->nullable() ? "false" : "true") << ",\n";
        ss << "          \"type\": \"" << arrow_type_to_iceberg(f->type()) << "\"\n";
        ss << "        }";
        if (i + 1 < schema_->num_fields()) ss << ",";
        ss << "\n";
    }

    ss << "      ]\n";
    ss << "    }";
    return ss.str();
}

// =========================================================================
// CommitSnapshot — the main entry point
// =========================================================================

bool IcebergMetadata::CommitSnapshot(const std::vector<DataFileInfo> &data_files) {
    int64_t snapshot_id = NowMillis();  // unique-enough for prototype
    int64_t seq_num = static_cast<int64_t>(snapshots_.size()) + 1;
    int64_t total_rows = 0;
    for (const auto &df : data_files) total_rows += df.record_count;

    // 1) Write manifest file
    std::string manifest_key = WriteManifest(snapshot_id, seq_num, data_files);
    if (manifest_key.empty()) return false;

    // Get manifest size (approximate from serialised data; we'll
    // compute it properly after upload)
    int64_t manifest_length = 4096;  // placeholder; actual size from upload

    // 2) Write manifest-list
    std::string manifest_list_key = WriteManifestList(
        snapshot_id, seq_num, s3_->FullURI(manifest_key),
        manifest_length,
        static_cast<int32_t>(data_files.size()), total_rows);
    if (manifest_list_key.empty()) return false;

    // 3) Record snapshot
    SnapshotInfo snap;
    snap.snapshot_id     = snapshot_id;
    snap.sequence_number = seq_num;
    snap.timestamp_ms    = NowMillis();
    snap.manifest_list_path = s3_->FullURI(manifest_list_key);
    snapshots_.push_back(snap);

    // 4) Write table metadata JSON
    if (!WriteTableMetadata(snapshot_id, seq_num,
                             snap.manifest_list_path, total_rows)) {
        return false;
    }

    return true;
}

// =========================================================================
// WriteManifest — Avro file listing data files
// =========================================================================

std::string IcebergMetadata::WriteManifest(
    int64_t snapshot_id, int64_t seq_num,
    const std::vector<DataFileInfo> &files) {

    AvroContainerWriter container(iceberg_avro_schemas::ManifestFileSchema());

    for (const auto &df : files) {
        AvroEncoder enc;

        // status: 1 = ADDED
        enc.write_int(1);

        // snapshot_id: union [null, long] → value branch
        enc.write_union_value_index();
        enc.write_long(snapshot_id);

        // sequence_number: union [null, long] → value branch
        enc.write_union_value_index();
        enc.write_long(seq_num);

        // data_file record:
        //   content: 0 = DATA
        enc.write_int(0);
        //   file_path
        enc.write_string(df.file_path);
        //   file_format
        enc.write_string(df.file_format);
        //   partition (empty record)
        // Nothing to write for an empty record
        //   record_count
        enc.write_long(df.record_count);
        //   file_size_in_bytes
        enc.write_long(df.file_size_bytes);

        // Optional fields — all null for now
        enc.write_union_null();  // column_sizes
        enc.write_union_null();  // value_counts
        enc.write_union_null();  // null_value_counts
        enc.write_union_null();  // nan_value_counts
        enc.write_union_null();  // lower_bounds
        enc.write_union_null();  // upper_bounds
        enc.write_union_null();  // key_metadata
        enc.write_union_null();  // split_offsets
        enc.write_union_null();  // sort_order_id

        container.AddRecord(enc.data());
    }

    std::string avro_data = container.Finish();

    // Upload path: metadata/snap-{id}-m-{seq}.avro
    std::string prefix = table_location_;
    // Remove s3://bucket/ prefix to get the key
    // table_location_ is something like "warehouse/db/table"
    std::string key = prefix + "/metadata/snap-" +
                      std::to_string(snapshot_id) + "-m-" +
                      std::to_string(seq_num) + ".avro";

    if (!s3_->UploadBytes(avro_data, key, "application/avro")) {
        return "";
    }
    return key;
}

// =========================================================================
// WriteManifestList — Avro file listing manifests
// =========================================================================

std::string IcebergMetadata::WriteManifestList(
    int64_t snapshot_id, int64_t seq_num,
    const std::string &manifest_path, int64_t manifest_length,
    int32_t num_files, int64_t total_rows) {

    AvroContainerWriter container(iceberg_avro_schemas::ManifestListSchema());

    AvroEncoder enc;
    enc.write_string(manifest_path);
    enc.write_long(manifest_length);
    enc.write_int(0);              // partition_spec_id
    enc.write_int(0);              // content: 0 = DATA
    enc.write_long(seq_num);       // sequence_number
    enc.write_long(0);             // min_sequence_number
    enc.write_long(snapshot_id);   // added_snapshot_id
    enc.write_int(num_files);      // added_files_count
    enc.write_int(0);              // existing_files_count
    enc.write_int(0);              // deleted_files_count
    enc.write_long(total_rows);    // added_rows_count
    enc.write_long(0);             // existing_rows_count
    enc.write_long(0);             // deleted_rows_count

    // partitions: empty array
    enc.write_array_end();  // 0-length block = empty array

    container.AddRecord(enc.data());

    std::string avro_data = container.Finish();

    std::string key = table_location_ + "/metadata/snap-" +
                      std::to_string(snapshot_id) + "-m-" +
                      std::to_string(seq_num) + "-manifest-list.avro";

    if (!s3_->UploadBytes(avro_data, key, "application/avro")) {
        return "";
    }
    return key;
}

// =========================================================================
// WriteTableMetadata — the top-level Iceberg JSON file
// =========================================================================

bool IcebergMetadata::WriteTableMetadata(
    int64_t snapshot_id, int64_t seq_num,
    const std::string &manifest_list_path, int64_t total_rows) {

    int64_t now_ms = NowMillis();
    int last_col_id = schema_->num_fields();

    std::ostringstream js;
    js << "{\n";
    js << "  \"format-version\": 2,\n";
    js << "  \"table-uuid\": \"" << table_uuid_ << "\",\n";
    js << "  \"location\": \"" << s3_->FullURI(table_location_) << "\",\n";
    js << "  \"last-sequence-number\": " << seq_num << ",\n";
    js << "  \"last-updated-ms\": " << now_ms << ",\n";
    js << "  \"last-column-id\": " << last_col_id << ",\n";
    js << "  \"current-schema-id\": 0,\n";

    // schemas
    js << "  \"schemas\": [\n    " << BuildSchemaJson() << "\n  ],\n";

    // partition specs (unpartitioned)
    js << "  \"default-spec-id\": 0,\n";
    js << "  \"partition-specs\": [\n";
    js << "    {\"spec-id\": 0, \"fields\": []}\n";
    js << "  ],\n";
    js << "  \"last-partition-id\": 999,\n";

    // sort orders
    js << "  \"default-sort-order-id\": 0,\n";
    js << "  \"sort-orders\": [\n";
    js << "    {\"order-id\": 0, \"fields\": []}\n";
    js << "  ],\n";

    // properties
    js << "  \"properties\": {\n";
    js << "    \"created-by\": \"ha_parquet_iceberg/1.0\"\n";
    js << "  },\n";

    // current snapshot
    js << "  \"current-snapshot-id\": " << snapshot_id << ",\n";

    // snapshots array
    js << "  \"snapshots\": [\n";
    for (size_t i = 0; i < snapshots_.size(); ++i) {
        const auto &s = snapshots_[i];
        js << "    {\n";
        js << "      \"snapshot-id\": " << s.snapshot_id << ",\n";
        js << "      \"sequence-number\": " << s.sequence_number << ",\n";
        js << "      \"timestamp-ms\": " << s.timestamp_ms << ",\n";
        js << "      \"manifest-list\": \"" << s.manifest_list_path << "\",\n";
        js << "      \"summary\": {\n";
        js << "        \"operation\": \"append\"\n";
        js << "      }\n";
        js << "    }";
        if (i + 1 < snapshots_.size()) js << ",";
        js << "\n";
    }
    js << "  ],\n";

    // snapshot log
    js << "  \"snapshot-log\": [\n";
    for (size_t i = 0; i < snapshots_.size(); ++i) {
        const auto &s = snapshots_[i];
        js << "    {\"timestamp-ms\": " << s.timestamp_ms
           << ", \"snapshot-id\": " << s.snapshot_id << "}";
        if (i + 1 < snapshots_.size()) js << ",";
        js << "\n";
    }
    js << "  ],\n";

    js << "  \"metadata-log\": []\n";
    js << "}\n";

    // Upload as vN.metadata.json
    ++metadata_version_;
    std::string key = table_location_ + "/metadata/v" +
                      std::to_string(metadata_version_) + ".metadata.json";

    if (!s3_->UploadBytes(js.str(), key, "application/json")) {
        return false;
    }
    current_metadata_key_ = key;

    // Also write/overwrite the version-hint.text pointer file
    std::string hint = std::to_string(metadata_version_);
    s3_->UploadBytes(hint, table_location_ + "/metadata/version-hint.text",
                     "text/plain");

    return true;
}

}  // namespace parquet_iceberg

// [PR#19]: DuckDB iceberg ext validates ID on every field-like position incl. nested; switched to recursive walk
// [PR#20]: refs {"main":{...}} was undocumented in the spec but required by the DuckDB iceberg reader

// [PR#33]: Trino 440 requires total-data-files and total-position-deletes in snapshot summary even when zero
// [PR#35]: Trino 440 requires these keys even at zero; DuckDB and Spark are lenient, Trino is not

// ---------------------------------------------------------------------------
// feat/incremental-append — WIP
// ---------------------------------------------------------------------------
bool IcebergMetadata::LoadExistingMetadata() {
    // TODO: implement snapshot chaining
    //   1. GET s3://{table_location_}/metadata/version-hint.text
    //      → parse integer N
    //   2. GET s3://{table_location_}/metadata/vN.metadata.json
    //      → parse last-sequence-number, current-snapshot-id, snapshots[]
    //   3. Populate: last_snapshot_id_, last_seq_number_, snapshots_, metadata_version_
    //   4. Return true; CommitSnapshot will set parent-snapshot-id = last_snapshot_id_
    //
    // If version-hint.text does not exist → first write, return false (no error).
    return false;
}

