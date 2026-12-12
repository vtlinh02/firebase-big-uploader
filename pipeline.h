#pragma once

#include <chrono>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

using Clock = std::chrono::steady_clock;
inline double elapsed(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

struct Shard {
    std::string source;
    std::filesystem::path archive, jsonl;
};

void processShards(const std::vector<Shard> &shards, int account, unsigned workers,
                   const std::function<void(const Shard &)> &download,
                   const std::function<void(const Shard &)> &decompress);
void reportMemory(const char *stage);
