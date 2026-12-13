#pragma once

#include <chrono>
#include <functional>
#include <string>
#include <vector>

using Clock = std::chrono::steady_clock;
inline double elapsed(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

using StreamReader = std::function<void(int)>;
void processShards(const std::vector<std::string> &shards, int account, Clock::time_point start,
                   const std::function<void(const std::string &, const StreamReader &)> &stream);
void reportMemory(const char *stage);
