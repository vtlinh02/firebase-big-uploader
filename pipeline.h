#pragma once

#include <chrono>
#include <filesystem>

using Clock = std::chrono::steady_clock;
inline double elapsed(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

void processJsonl(const std::filesystem::path &path, int account, unsigned workers);
void reportMemory(const char *stage);
