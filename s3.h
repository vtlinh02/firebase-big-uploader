#pragma once

#include <cstddef>
#include <memory>
#include <string>

std::string s3BatchName(size_t partition);

class S3Uploads {
    struct Impl;
    std::unique_ptr<Impl> impl;

public:
    S3Uploads(const std::string &bucket, const std::string &region, std::string prefix, std::string successKey);
    ~S3Uploads();

    void submit(size_t partition, std::unique_ptr<char[]> bytes, size_t size);
    void finish();
};
