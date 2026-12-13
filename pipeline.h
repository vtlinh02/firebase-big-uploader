#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using Clock = std::chrono::steady_clock;
inline constexpr size_t PartitionCount = 50;
inline double elapsed(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

using ReadBytes = std::function<size_t(void *, size_t)>;
using StreamConsumer = std::function<void(const ReadBytes &)>;
struct ShardProgress {
    const char *stage = "process_shard";
    uint64_t compressedReceived = 0;
    std::optional<uint64_t> compressedConsumed, compressedSize;
    std::string generation;
    unsigned retries = 0;
};
class FailureLog;
using StreamSource = std::function<void(const std::string &, ShardProgress &, const StreamConsumer &)>;
using UploadBatch = std::function<void(size_t, std::unique_ptr<char[]>, size_t)>;
void processShards(const std::vector<std::string> &shards, int account, Clock::time_point start,
                   const StreamSource &stream, FailureLog &failures, const UploadBatch &upload = {});
void reportMemory(const char *stage);
