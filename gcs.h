#pragma once

#include "pipeline.h"
#include <mutex>

class GcsClient {
    std::mutex tokenMutex;
    std::string accessToken;
    Clock::time_point refreshAt{};

    std::string token(const std::string &rejected = {});

public:
    void stream(const std::string &source, const StreamConsumer &consume);
};
