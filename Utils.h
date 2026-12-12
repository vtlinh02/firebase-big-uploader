#ifndef FIREBASE_UPLOADER_UTILS_H
#define FIREBASE_UPLOADER_UTILS_H

#include <chrono>
#include <cstdint>
#include <ctime>
#include <string>

namespace eventcore::utils {
inline int64_t getNowEpochInMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

inline std::string getEpochStr(uint64_t epochInSecs, const std::string &format) {
    const auto epoch = static_cast<std::time_t>(epochInSecs);
    std::tm utc{};
    gmtime_r(&epoch, &utc);
    char output[200]{};
    std::strftime(output, sizeof(output), format.c_str(), &utc);
    return output;
}
} // namespace eventcore::utils

#endif // FIREBASE_UPLOADER_UTILS_H
