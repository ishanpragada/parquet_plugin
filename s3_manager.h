#pragma once
// s3_manager.h — S3 upload utilities with multipart support
//
// Wraps the AWS C++ SDK to provide:
//   - Simple PutObject for small files (metadata JSON, manifests)
//   - Multipart upload for large files (Parquet data files)
//   - Atomic write semantics via temp-key + copy + delete

#include <aws/core/Aws.h>
#include <aws/s3/S3Client.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace parquet_iceberg {

struct S3Config {
    std::string region   = "us-east-1";
    std::string bucket;
    std::string prefix;              // e.g. "warehouse/db/table"
    std::string endpoint_override;   // optional: for MinIO, LocalStack, etc.
    bool        path_style = false;  // true for MinIO
    int64_t     multipart_threshold = 64 * 1024 * 1024;   // 64 MiB
    int64_t     part_size           = 16 * 1024 * 1024;    // 16 MiB per part
};

class S3Manager {
public:
    explicit S3Manager(const S3Config &cfg);
    ~S3Manager();

    // Initialise the AWS SDK + client.  Call once.
    bool Init();

    // Upload a local file to s3://bucket/key.
    // Uses multipart if file exceeds multipart_threshold.
    bool UploadFile(const std::string &local_path,
                    const std::string &s3_key);

    // Upload raw bytes (useful for JSON metadata, Avro manifests).
    bool UploadBytes(const std::string &data,
                     const std::string &s3_key,
                     const std::string &content_type = "application/octet-stream");

    // Atomic write: upload to a temp key, then copy to final key.
    // Ensures readers never see a partial file.
    bool AtomicUploadFile(const std::string &local_path,
                          const std::string &s3_key);

    // Check if a key exists.
    bool KeyExists(const std::string &s3_key);

    // Delete a key.
    bool DeleteKey(const std::string &s3_key);

    // Full S3 URI for a key.
    std::string FullURI(const std::string &s3_key) const;

    const S3Config &config() const { return cfg_; }

private:
    bool MultipartUpload(const std::string &local_path,
                         const std::string &s3_key);

    S3Config cfg_;
    std::shared_ptr<Aws::S3::S3Client> client_;
    bool sdk_initialized_ = false;
};

}  // namespace parquet_iceberg

// [PR#16]: endpointOverride + ForcePathStyle=true; virtual-host style breaks on custom endpoints
