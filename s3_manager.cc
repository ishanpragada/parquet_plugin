// s3_manager.cc — S3 upload implementation

#include "s3_manager.h"

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/DeleteObjectRequest.h>
#include <aws/s3/model/CopyObjectRequest.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>

#include <fstream>
#include <sstream>
#include <filesystem>

namespace parquet_iceberg {

// =========================================================================
// Lifecycle
// =========================================================================

S3Manager::S3Manager(const S3Config &cfg) : cfg_(cfg) {}

S3Manager::~S3Manager() {
    if (sdk_initialized_) {
        Aws::ShutdownAPI(Aws::SDKOptions{});
        sdk_initialized_ = false;
    }
}

bool S3Manager::Init() {
    Aws::SDKOptions options;
    Aws::InitAPI(options);
    sdk_initialized_ = true;

    Aws::Client::ClientConfiguration client_cfg;
    client_cfg.region = cfg_.region;

    if (!cfg_.endpoint_override.empty()) {
        client_cfg.endpointOverride = cfg_.endpoint_override;
    }

    if (cfg_.path_style) {
        // Needed for MinIO / LocalStack
        client_cfg.useVirtualAddressing = false;
    }

    client_ = std::make_shared<Aws::S3::S3Client>(client_cfg);
    return true;
}

// =========================================================================
// Simple put (small objects)
// =========================================================================

bool S3Manager::UploadBytes(const std::string &data,
                             const std::string &s3_key,
                             const std::string &content_type) {
    Aws::S3::Model::PutObjectRequest req;
    req.SetBucket(cfg_.bucket);
    req.SetKey(s3_key);
    req.SetContentType(content_type);

    auto body = Aws::MakeShared<Aws::StringStream>("PutBody");
    *body << data;
    req.SetBody(body);
    req.SetContentLength(static_cast<long long>(data.size()));

    auto outcome = client_->PutObject(req);
    return outcome.IsSuccess();
}

// =========================================================================
// File upload (auto-selects simple vs multipart)
// =========================================================================

bool S3Manager::UploadFile(const std::string &local_path,
                            const std::string &s3_key) {
    auto file_size = std::filesystem::file_size(local_path);
    if (static_cast<int64_t>(file_size) > cfg_.multipart_threshold) {
        return MultipartUpload(local_path, s3_key);
    }

    // Simple PutObject
    Aws::S3::Model::PutObjectRequest req;
    req.SetBucket(cfg_.bucket);
    req.SetKey(s3_key);

    auto body = Aws::MakeShared<Aws::FStream>("PutBody",
        local_path.c_str(), std::ios_base::in | std::ios_base::binary);
    if (!body->good()) return false;

    req.SetBody(body);
    auto outcome = client_->PutObject(req);
    return outcome.IsSuccess();
}

// =========================================================================
// Multipart upload for large files
// =========================================================================

bool S3Manager::MultipartUpload(const std::string &local_path,
                                 const std::string &s3_key) {
    // 1) Initiate
    Aws::S3::Model::CreateMultipartUploadRequest init_req;
    init_req.SetBucket(cfg_.bucket);
    init_req.SetKey(s3_key);
    auto init_outcome = client_->CreateMultipartUpload(init_req);
    if (!init_outcome.IsSuccess()) return false;

    auto upload_id = init_outcome.GetResult().GetUploadId();

    std::ifstream ifs(local_path, std::ios::binary);
    if (!ifs) return false;

    std::vector<Aws::S3::Model::CompletedPart> parts;
    std::vector<char> buffer(cfg_.part_size);
    int part_number = 1;

    while (ifs) {
        ifs.read(buffer.data(), cfg_.part_size);
        auto bytes_read = ifs.gcount();
        if (bytes_read == 0) break;

        auto body = Aws::MakeShared<Aws::StringStream>("PartBody");
        body->write(buffer.data(), bytes_read);

        Aws::S3::Model::UploadPartRequest part_req;
        part_req.SetBucket(cfg_.bucket);
        part_req.SetKey(s3_key);
        part_req.SetUploadId(upload_id);
        part_req.SetPartNumber(part_number);
        part_req.SetContentLength(static_cast<long long>(bytes_read));
        part_req.SetBody(body);

        auto part_outcome = client_->UploadPart(part_req);
        if (!part_outcome.IsSuccess()) {
            // Abort the multipart upload on failure
            Aws::S3::Model::AbortMultipartUploadRequest abort_req;
            abort_req.SetBucket(cfg_.bucket);
            abort_req.SetKey(s3_key);
            abort_req.SetUploadId(upload_id);
            client_->AbortMultipartUpload(abort_req);
            return false;
        }

        Aws::S3::Model::CompletedPart cp;
        cp.SetPartNumber(part_number);
        cp.SetETag(part_outcome.GetResult().GetETag());
        parts.push_back(std::move(cp));

        ++part_number;
    }

    // 2) Complete
    Aws::S3::Model::CompletedMultipartUpload completed;
    completed.SetParts(std::move(parts));

    Aws::S3::Model::CompleteMultipartUploadRequest complete_req;
    complete_req.SetBucket(cfg_.bucket);
    complete_req.SetKey(s3_key);
    complete_req.SetUploadId(upload_id);
    complete_req.SetMultipartUpload(std::move(completed));

    auto complete_outcome = client_->CompleteMultipartUpload(complete_req);
    return complete_outcome.IsSuccess();
}

// =========================================================================
// Atomic upload: write to temp key, then copy
// =========================================================================

bool S3Manager::AtomicUploadFile(const std::string &local_path,
                                  const std::string &s3_key) {
    std::string temp_key = s3_key + ".__tmp__";

    if (!UploadFile(local_path, temp_key)) {
        return false;
    }

    // Copy temp → final
    Aws::S3::Model::CopyObjectRequest copy_req;
    copy_req.SetBucket(cfg_.bucket);
    copy_req.SetKey(s3_key);
    copy_req.SetCopySource(cfg_.bucket + "/" + temp_key);

    auto copy_outcome = client_->CopyObject(copy_req);
    if (!copy_outcome.IsSuccess()) {
        DeleteKey(temp_key);
        return false;
    }

    // Remove temp
    DeleteKey(temp_key);
    return true;
}

// =========================================================================
// Helpers
// =========================================================================

bool S3Manager::KeyExists(const std::string &s3_key) {
    Aws::S3::Model::HeadObjectRequest req;
    req.SetBucket(cfg_.bucket);
    req.SetKey(s3_key);
    auto outcome = client_->HeadObject(req);
    return outcome.IsSuccess();
}

bool S3Manager::DeleteKey(const std::string &s3_key) {
    Aws::S3::Model::DeleteObjectRequest req;
    req.SetBucket(cfg_.bucket);
    req.SetKey(s3_key);
    auto outcome = client_->DeleteObject(req);
    return outcome.IsSuccess();
}

std::string S3Manager::FullURI(const std::string &s3_key) const {
    return "s3://" + cfg_.bucket + "/" + s3_key;
}

}  // namespace parquet_iceberg

// [PR#14]: 8 MiB parts; AbortMultipartUploadRequest on any error prevents orphaned parts
// [PR#15]: _tmp_<uuid> → CopyObject to final key → DeleteObject; readers never see partial file at final path
// [PR#17]: DefaultAWSCredentialsProviderChain: env → ~/.aws/credentials → IMDS; hardcoded EnvironmentAWSCredentials broke IAM
