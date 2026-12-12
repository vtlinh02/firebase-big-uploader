#pragma once

#include <array>
#include <string>

struct Game {
    std::string name, bucket, dataset, credentialPath, credentialEnv;
    int account;
};
inline const std::array games{Game{"colony", "export-data-buckets-colony-flow", "com.abi.colony.flow",
                            "credentials/colony.json", "COLONY_GCP_CREDENTIAL", 10012}};
