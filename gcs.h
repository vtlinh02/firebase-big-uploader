#pragma once

#include "pipeline.h"
#include <mutex>

class GcsClient {
    std::mutex tokenMutex;
    std::string accessToken;
    Clock::time_point refreshAt{};

    std::string token(const std::string &rejected = {});

public:
    std::vector<std::string> listShards(const std::string &bucket, const std::string &prefix);
    void stream(const std::string &source, ShardProgress &progress, const StreamConsumer &consume);
};
