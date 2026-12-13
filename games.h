#pragma once

#include <string>
#include <vector>

struct Game {
    int account;
    std::string dataset, bucket, creds_path, startDate, endDate;
};

inline const std::vector<Game> games{
    // org (account ID), dataset, GCS bucket, creds_path, startDate, endDate
    {10012, "com.abi.colony.flow", "export-data-buckets-colony-flow", "credentials/colony.json", "2026-12-08", "2026-12-08"},
};
