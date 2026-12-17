#pragma once

#include <string>
#include <vector>

struct Game {
    int account;
    std::string dataset, project_id, dataset_id, creds_path, startDate, endDate;
};

inline const std::vector<Game> games{
    // org (account ID), dataset, BigQuery project_id, BigQuery dataset_id, creds_path, startDate, endDate
    {10012, "com.abi.colony.flow", "colony-flow", "analytics_541300390", "credentials/colony.json", "2026-12-08", "2026-12-08"},
};
