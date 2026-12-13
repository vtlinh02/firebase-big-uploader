#pragma once

#include <cstdio>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

struct ShardProgress;

class FailureLog {
    std::mutex mutex;
    std::unique_ptr<FILE, int (*)(FILE *)> file{nullptr, fclose};

public:
    // Set before the shard workers are started.
    std::string s3Run, s3SuccessMarker, mergedLog;

    void record(std::string_view error, std::string_view source = {},
                const ShardProgress *progress = nullptr) noexcept;
};
