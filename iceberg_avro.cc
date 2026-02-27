// iceberg_avro.cc — Minimal Avro binary encoding implementation

#include "iceberg_avro.h"

#include <cstring>
#include <random>

namespace parquet_iceberg {

// =========================================================================
// AvroEncoder — zigzag + variable-length encoding per Avro spec
// =========================================================================

void AvroEncoder::encode_varint(int64_t v) {
    // Zigzag encode, then write as unsigned varint
    uint64_t n = static_cast<uint64_t>((v << 1) ^ (v >> 63));
    while (n > 0x7F) {
        buf_.push_back(static_cast<uint8_t>((n & 0x7F) | 0x80));
        n >>= 7;
    }
    buf_.push_back(static_cast<uint8_t>(n));
}

void AvroEncoder::write_boolean(bool v) {
    buf_.push_back(v ? 1 : 0);
}

void AvroEncoder::write_int(int32_t v) {
    encode_varint(static_cast<int64_t>(v));
}

void AvroEncoder::write_long(int64_t v) {
    encode_varint(v);
}

void AvroEncoder::write_float(float v) {
    uint8_t bytes[4];
    std::memcpy(bytes, &v, 4);
    buf_.insert(buf_.end(), bytes, bytes + 4);
}

void AvroEncoder::write_double(double v) {
    uint8_t bytes[8];
    std::memcpy(bytes, &v, 8);
    buf_.insert(buf_.end(), bytes, bytes + 8);
}

void AvroEncoder::write_bytes(const std::string &v) {
    encode_varint(static_cast<int64_t>(v.size()));
    buf_.insert(buf_.end(), v.begin(), v.end());
}

void AvroEncoder::write_string(const std::string &v) {
    // Avro strings are encoded the same as bytes
    write_bytes(v);
}

void AvroEncoder::write_union_null() {
    encode_varint(0);  // index 0 = null branch
}

void AvroEncoder::write_union_value_index() {
    encode_varint(1);  // index 1 = value branch
}

void AvroEncoder::write_array_start(int64_t count) {
    if (count > 0) {
        encode_varint(count);
    }
}

void AvroEncoder::write_array_end() {
    encode_varint(0);  // zero-length block terminates
}

void AvroEncoder::write_map_start(int64_t count) {
    if (count > 0) {
        encode_varint(count);
    }
}

void AvroEncoder::write_map_end() {
    encode_varint(0);
}

// =========================================================================
// AvroContainerWriter — Object Container File format
// =========================================================================

AvroContainerWriter::AvroContainerWriter(const std::string &schema_json)
    : schema_json_(schema_json) {
    // Generate random 16-byte sync marker
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint8_t> dist(0, 255);
    for (int i = 0; i < 16; ++i) {
        sync_marker_[i] = dist(gen);
    }
}

void AvroContainerWriter::AddRecord(const std::vector<uint8_t> &encoded_record) {
    records_.push_back(encoded_record);
}

std::string AvroContainerWriter::Finish() {
    AvroEncoder header_enc;
    std::string result;

    // 1) Magic bytes
    result += "Obj";
    result += '\x01';

    // 2) File header: map of metadata
    AvroEncoder meta_enc;
    // Two entries: "avro.schema" and "avro.codec"
    meta_enc.write_map_start(2);

    meta_enc.write_string("avro.schema");
    meta_enc.write_bytes(schema_json_);

    meta_enc.write_string("avro.codec");
    meta_enc.write_bytes("null");  // no compression

    meta_enc.write_map_end();

    result.append(reinterpret_cast<const char *>(meta_enc.data().data()),
                  meta_enc.data().size());

    // 3) Sync marker
    result.append(reinterpret_cast<const char *>(sync_marker_), 16);

    // 4) Data blocks — we write all records in a single block
    if (!records_.empty()) {
        // Concatenate all encoded records
        std::vector<uint8_t> block_data;
        for (const auto &rec : records_) {
            block_data.insert(block_data.end(), rec.begin(), rec.end());
        }

        AvroEncoder block_header;
        block_header.write_long(static_cast<int64_t>(records_.size()));
        block_header.write_long(static_cast<int64_t>(block_data.size()));

        result.append(
            reinterpret_cast<const char *>(block_header.data().data()),
            block_header.data().size());
        result.append(
            reinterpret_cast<const char *>(block_data.data()),
            block_data.size());

        // Sync marker after block
        result.append(reinterpret_cast<const char *>(sync_marker_), 16);
    }

    return result;
}

// =========================================================================
// Iceberg Avro schemas
// =========================================================================

namespace iceberg_avro_schemas {

std::string ManifestListSchema() {
    // Simplified Iceberg v2 manifest-list Avro schema
    return R"({
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path",      "type": "string"},
    {"name": "manifest_length",    "type": "long"},
    {"name": "partition_spec_id",  "type": "int"},
    {"name": "content",            "type": "int"},
    {"name": "sequence_number",    "type": "long"},
    {"name": "min_sequence_number","type": "long"},
    {"name": "added_snapshot_id",  "type": "long"},
    {"name": "added_files_count",  "type": "int"},
    {"name": "existing_files_count","type": "int"},
    {"name": "deleted_files_count","type": "int"},
    {"name": "added_rows_count",   "type": "long"},
    {"name": "existing_rows_count","type": "long"},
    {"name": "deleted_rows_count", "type": "long"},
    {"name": "partitions",         "type": {"type": "array", "items": {
      "type": "record",
      "name": "field_summary",
      "fields": [
        {"name": "contains_null", "type": "boolean"},
        {"name": "contains_nan",  "type": ["null","boolean"], "default": null},
        {"name": "lower_bound",   "type": ["null","bytes"],   "default": null},
        {"name": "upper_bound",   "type": ["null","bytes"],   "default": null}
      ]
    }, "default": []}}
  ]
})";
}

std::string ManifestFileSchema() {
    // Simplified Iceberg v2 manifest-entry Avro schema
    // The "data_file" record describes each Parquet file
    return R"({
  "type": "record",
  "name": "manifest_entry",
  "fields": [
    {"name": "status",      "type": "int"},
    {"name": "snapshot_id", "type": ["null","long"], "default": null},
    {"name": "sequence_number", "type": ["null","long"], "default": null},
    {"name": "data_file", "type": {
      "type": "record",
      "name": "r2",
      "fields": [
        {"name": "content",        "type": "int"},
        {"name": "file_path",      "type": "string"},
        {"name": "file_format",    "type": "string"},
        {"name": "partition",      "type": {"type": "record", "name": "r102", "fields": []}},
        {"name": "record_count",   "type": "long"},
        {"name": "file_size_in_bytes", "type": "long"},
        {"name": "column_sizes",   "type": ["null", {"type": "map", "values": "long"}], "default": null},
        {"name": "value_counts",   "type": ["null", {"type": "map", "values": "long"}], "default": null},
        {"name": "null_value_counts", "type": ["null", {"type": "map", "values": "long"}], "default": null},
        {"name": "nan_value_counts",  "type": ["null", {"type": "map", "values": "long"}], "default": null},
        {"name": "lower_bounds",   "type": ["null", {"type": "map", "values": "bytes"}], "default": null},
        {"name": "upper_bounds",   "type": ["null", {"type": "map", "values": "bytes"}], "default": null},
        {"name": "key_metadata",   "type": ["null","bytes"], "default": null},
        {"name": "split_offsets",  "type": ["null", {"type": "array", "items": "long"}], "default": null},
        {"name": "sort_order_id",  "type": ["null","int"], "default": null}
      ]
    }}
  ]
})";
}

}  // namespace iceberg_avro_schemas

}  // namespace parquet_iceberg

// [PR#22]: lower/upper bounds: Iceberg single-value format — ints LE, decimals two's-comp BE (contradicts Avro byte order)
// [PR#23]: manifest list is itself an OCF; one manifest_file entry per data file; counts rolled up from entries
// [PR#24]: Avro §3.2 zig-zag: n→(n<<1)^(n>>63); straight varint made negative int64 IDs parse as enormous positives
// [PR#25]: spec says sync marker should be random; Spark 3.3 treats all-zero as sentinel and rejects the file
// [PR#31]: DuckDB round-trip clean after refs field added (PR#20); ran all 12 fixture schemas
// [PR#32]: Spark rejected decimal bounds before PR#34; all other types passed Spark 3.5 fixture suite
// [PR#34]: Spark wants minimum-byte two's-comp; trim 0x00/0xFF prefix while preserving sign bit
