#ifndef EVENTCORE_FIREBASEREFORMAT_H
#define EVENTCORE_FIREBASEREFORMAT_H

#include <cstdint>
#include <ctime>
#include <simdjson.h>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace eventcore {
    class FirebaseReformat {
    public:
        std::pair<std::string, bool> reformatRow(int32_t accountId, std::string_view data, std::vector<int8_t> &scratch,
                                                 simdjson::ondemand::parser &parser,
                                                 std::stringstream &ss, std::string &userPseudoId);

        static std::string parsePARAM(std::string_view input);

    private:
        class EpochConverter {
        public:
            // Constructor to initialize the tm structure once
            EpochConverter() { timeInfo = {}; }

            std::string convertEpochToDate(uint64_t epochMilliseconds) {
                // Convert milliseconds to seconds
                time_t epochSeconds = epochMilliseconds / 1000;

                // Convert epoch time to tm structure (UTC)
                gmtime_r(&epochSeconds, &timeInfo); // Use gmtime_r for thread safety and to avoid
                // allocating a new tm structure each time

                // Format the time as yyyy-mm-dd
                strftime(dateBuffer, sizeof(dateBuffer), "%Y%m%d", &timeInfo);

                // Return the formatted date string
                return std::string{dateBuffer};
            }

        private:
            tm timeInfo; // Reused tm structure
            char dateBuffer[11]; // Buffer to hold the formatted date string
        };

        EpochConverter converter;
        const std::unordered_set<std::string_view> reservedKeys{
            "day",
            "days",
            "event_params",
            "user_properties",
            "event_value_in_usd",
            "user_id",
            "user_pseudo_id",
            "event_date",
            "event_name",
            "install_day",
            "retention_day",
            "geo",
            "device",
            "traffic",
            "platform",
            "type",
            "include",
            "as",
            "time",
            "step"
        };
        std::vector<std::string> daysOfWeek{
            "0 - Sunday", "1 - Monday", "2 - Tuesday",
            "3 - Wednesday", "4 - Thursday", "5 - Friday",
            "6 - Saturday"
        };
    };
} // namespace eventcore

#endif // EVENTCORE_FIREBASEREFORMAT_H
