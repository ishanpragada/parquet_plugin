#pragma once
// iceberg_avro.h — Minimal Avro container writer for Iceberg manifests
//
// Implements just enough of the Avro Object Container File format to
// produce valid manifest-list and manifest files that Spark/Trino/etc
// can read.  No general-purpose Avro library dependency needed.
//
// Avro container format:
//   Magic "Obj\x01"
//   Header (file metadata map + sync marker)
//   Block* (count, size, encoded data, sync marker)

#include <cstdint>
#include <string>
#include <vector>

namespace parquet_iceberg {

// Raw Avro encoding helpers
class AvroEncoder {
public:
    void write_null() {}
    void write_boolean(bool v);
    void write_int(int32_t v);
    void write_long(int64_t v);
    void write_float(float v);
    void write_double(double v);
    void write_bytes(const std::string &v);
    void write_string(const std::string &v);

    // Union index (for nullable fields: [null, T])
    void write_union_null();            // writes index 0
    void write_union_value_index();     // writes index 1

    // Array/map helpers
    void write_array_start(int64_t count);
    void write_array_end();
    void write_map_start(int64_t count);
    void write_map_end();

    const std::vector<uint8_t> &data() const { return buf_; }
    void clear() { buf_.clear(); }

private:
    void encode_varint(int64_t v);
    std::vector<uint8_t> buf_;
};

// Writes a complete Avro Object Container File
class AvroContainerWriter {
public:
    // `schema_json` is the Avro schema as a JSON string
    explicit AvroContainerWriter(const std::string &schema_json);

    // Add one encoded record (the caller uses AvroEncoder to build it)
    void AddRecord(const std::vector<uint8_t> &encoded_record);

    // Serialise to a complete Avro container file
    std::string Finish();

private:
    std::string schema_json_;
    std::vector<std::vector<uint8_t>> records_;
    uint8_t sync_marker_[16];
};

// Pre-built Avro schemas for Iceberg
namespace iceberg_avro_schemas {

// Schema for manifest-list files (Iceberg v2)
std::string ManifestListSchema();

// Schema for manifest files (Iceberg v2)
std::string ManifestFileSchema();

}  // namespace iceberg_avro_schemas

}  // namespace parquet_iceberg
