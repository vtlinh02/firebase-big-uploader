#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <string>
#include <vector>

using Clock = std::chrono::steady_clock;
inline double elapsed(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

using ReadBytes = std::function<size_t(void *, size_t)>;
using StreamConsumer = std::function<void(const ReadBytes &)>;
using StreamSource = std::function<void(const std::string &, const StreamConsumer &)>;
void processShards(const std::vector<std::string> &shards, int account, Clock::time_point start,
                   const StreamSource &stream);
void reportMemory(const char *stage);
