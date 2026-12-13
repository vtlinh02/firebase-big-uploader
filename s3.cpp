#include "s3.h"
#include "pipeline.h"
#include "Utils.h"

#include <aws/crt/Api.h>
#include <aws/crt/auth/Credentials.h>
#include <aws/crt/io/Bootstrap.h>
#include <aws/crt/s3/S3.h>

#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace crt = Aws::Crt;

namespace {
constexpr size_t UploadLimit = 16;

crt::ByteCursor cursor(std::string_view s) {
    return crt::ByteCursorFromArray(reinterpret_cast<const uint8_t *>(s.data()), s.size());
}
}

std::string s3BatchName(size_t partition) {
    thread_local std::random_device random;
    const auto number = std::uniform_int_distribution<uint64_t>{}(random);
    return std::to_string(PartitionCount) + "_" + std::to_string(partition) + "_" +
        std::to_string(number) + "." + std::to_string(eventcore::utils::getNowEpochInMillis()) + ".zstd";
}

struct S3Uploads::Impl {
    crt::ApiHandle api;
    crt::Io::EventLoopGroup eventLoops{2};
    crt::Io::DefaultHostResolver resolver{eventLoops, 8, 30};
    crt::Io::ClientBootstrap bootstrap{eventLoops, resolver};
    std::unique_ptr<crt::S3::S3Client> client;
    const bool pathStyle;
    const std::string host, bucketPath, prefix, successKey;

    std::mutex mutex;
    std::condition_variable changed;
    size_t inFlight = 0, uploaded = 0, uploadedBytes = 0;
    bool stopped = false;
    std::string error;

    Impl(const std::string &bucket, const std::string &region, std::string prefix, std::string successKey)
        : pathStyle(bucket.find('.') != std::string::npos),
          host((pathStyle ? "s3." : bucket + ".s3.") + region + ".amazonaws.com"),
          bucketPath(pathStyle ? "/" + bucket : ""), prefix(std::move(prefix)), successKey(std::move(successKey)) {
        if (!bootstrap) throw std::runtime_error("Cannot initialize AWS CRT networking");
        crt::Auth::CredentialsProviderChainDefaultConfig credentials;
        credentials.Bootstrap = &bootstrap;
        const auto provider = crt::Auth::CredentialsProvider::CreateCredentialsProviderChainDefault(credentials);
        if (!provider) throw std::runtime_error("Cannot initialize AWS credential provider");
        crt::S3::S3ClientConfig config(provider);
        config.SetRegion(region.c_str()).SetClientBootstrap(bootstrap).SetConnectTimeoutMs(10000);
        config.SetClientShutdownCallback([this] {
            std::lock_guard lock(mutex);
            stopped = true;
            changed.notify_all();
        });
        auto candidate = std::make_unique<crt::S3::S3Client>(config);
        if (!*candidate)
            throw std::runtime_error(std::string("Cannot initialize S3 client: ") +
                                     crt::ErrorDebugString(candidate->LastError()));
        client = std::move(candidate);
    }

    ~Impl() {
        wait();
        client.reset();
        std::unique_lock lock(mutex);
        changed.wait(lock, [&] { return stopped; });
    }

    void wait() {
        std::unique_lock lock(mutex);
        changed.wait(lock, [&] { return inFlight == 0; });
    }

    void check() {
        std::lock_guard lock(mutex);
        if (!error.empty()) throw std::runtime_error(error);
    }

    void put(const std::string &key, std::unique_ptr<char[]> bytes, size_t size, bool marker = false) {
        auto request = std::make_shared<crt::Http::HttpRequest>();
        if (!*request || !request->SetMethod(cursor("PUT")) || !request->SetPath(cursor(bucketPath + "/" + key)) ||
            !request->AddHeader({cursor("Host"), cursor(host), AWS_HTTP_HEADER_COMPRESSION_USE_CACHE}) ||
            !request->AddHeader({cursor("Content-Type"), cursor(marker ? "application/octet-stream" : "application/zstd"),
                                 AWS_HTTP_HEADER_COMPRESSION_USE_CACHE}))
            throw std::runtime_error("Cannot construct S3 PUT for " + key);

        // CRT uses a view of the compressed buffer until all attempts have shut down.
        std::shared_ptr<char[]> body(std::move(bytes));
        const auto buffer = cursor(size ? std::string_view(body.get(), size) : std::string_view{});
        auto options = crt::S3::S3PutObjectMetaRequestOptions::Create(request, buffer);
        if (!options) throw std::runtime_error("Cannot prepare S3 PUT for " + key);
        using namespace crt::S3;
        options->SetChecksumConfig(S3ChecksumConfig{}
            .SetLocation(S3ChecksumLocation::Header).SetChecksumAlgorithm(S3ChecksumAlgorithm::Crc32c));
        options->SetFinishCallback([this, key, size, marker](const S3MetaRequestResult &result) {
            std::lock_guard lock(mutex);
            if (result.IsSuccess()) {
                if (!marker) {
                    ++uploaded;
                    uploadedBytes += size;
                }
            } else if (error.empty()) {
                error = "S3 PUT failed for " + key + " (HTTP " + std::to_string(result.responseStatus) +
                        ", " + crt::ErrorDebugString(result.errorCode) + ")";
                changed.notify_all();
            }
        });
        options->SetShutdownCallback([this, body = std::move(body)]() mutable {
            body.reset();
            std::lock_guard lock(mutex);
            --inFlight;
            changed.notify_all();
        });

        std::unique_lock lock(mutex);
        changed.wait(lock, [&] { return inFlight < UploadLimit || !error.empty(); });
        if (!error.empty()) throw std::runtime_error(error);
        ++inFlight;
        if (!client->MakeMetaRequest(*options)) {
            --inFlight;
            error = "Cannot start S3 PUT for " + key + ": " + crt::ErrorDebugString(client->LastError());
            changed.notify_all();
            throw std::runtime_error(error);
        }
    }
};

S3Uploads::S3Uploads(const std::string &bucket, const std::string &region, std::string prefix, std::string successKey)
    : impl(std::make_unique<Impl>(bucket, region, std::move(prefix), std::move(successKey))) {
    std::cout << "s3_run=s3://" << bucket << "/" << impl->prefix << '/' << std::endl;
    std::cout << "s3_success_marker=s3://" << bucket << "/" << impl->successKey << std::endl;
}

S3Uploads::~S3Uploads() = default;

void S3Uploads::submit(size_t partition, std::unique_ptr<char[]> bytes, size_t size) {
    impl->put(impl->prefix + "/" + s3BatchName(partition), std::move(bytes), size);
}

void S3Uploads::finish() {
    impl->wait();
    impl->check();
    impl->put(impl->successKey, nullptr, 0, true);
    impl->wait();
    impl->check();
    std::cout << "s3_uploaded_batches=" << impl->uploaded << " s3_uploaded_bytes=" << impl->uploadedBytes << '\n';
}
