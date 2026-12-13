#pragma once

#include <string>
#include <unordered_set>
#include <vector>

std::unordered_set<std::string> listTrackedShards(const std::string &folder);
void writeTrackedShards(const std::string &folder, const std::vector<std::string> &shards);
