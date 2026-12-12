#include "FirebaseReformat.h"
#include "Utils.h"
#include <cstring>
#include <iomanip>
#include <limits>

std::string eventcore::FirebaseReformat::parsePARAM(std::string_view input) {
    std::string output = "{";
    std::vector<std::string> pairs;
    size_t startPos = 0, endPos;

    while ((startPos = input.find(R"({"Name":")", startPos)) != std::string::npos) {
        startPos += 9; // Move past "{\"Name\":\""
        endPos = input.find("\",", startPos);
        std::string_view name = input.substr(startPos, endPos - startPos);

        startPos = input.find("\"Value\":", endPos) + 8;
        endPos = input.find('}', startPos);
        std::string_view value = input.substr(startPos, endPos - startPos);

        pairs.push_back("\"" + std::string(name) + "\":" + std::string(value));

        startPos = endPos + 1;
    }

    for (size_t i = 0; i < pairs.size(); ++i) {
        output += pairs[i];
        if (i < pairs.size() - 1) {
            output += ",";
        }
    }

    output += "}";
    return output;
}

inline bool ascii_is_space(unsigned char c) {
    // JSON whitespace: space, tab, LF, CR
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

// Very fast heuristic: "does this look like a JSON object?"
inline bool looks_like_json_object(std::string_view s) noexcept {
    std::size_t n = s.size();
    std::size_t i = 0;

    // Trim leading whitespace
    while (i < n && ascii_is_space(static_cast<unsigned char>(s[i]))) {
        ++i;
    }
    if (i == n)
        return false; // all whitespace

    // Must start with '{'
    if (s[i] != '{') {
        return false;
    }

    // Trim trailing whitespace (use j as end index)
    std::size_t j = n;
    while (j > i && ascii_is_space(static_cast<unsigned char>(s[j - 1]))) {
        --j;
    }

    // Need at least "{}"
    if (j <= i + 1) {
        return false;
    }

    // Must end with '}'
    if (s[j - 1] != '}') {
        return false;
    }

    // Require at least one ':' between { and }
    // Scan only within (i, j-1) => [i+1, j-2]
    const std::size_t inner_end = j - 1;
    for (std::size_t k = i + 1; k < inner_end; ++k) {
        if (s[k] == ':') {
            return true;
        }
    }

    return false;
}

std::pair<std::string, bool> eventcore::FirebaseReformat::reformatRow(
    int32_t accountId, std::string_view data, std::vector<int8_t> &scratch,
    simdjson::ondemand::parser &parser, std::stringstream &ss, std::string &userPseudoId) {
    auto succeeded = true;
    auto minLength = data.length() + simdjson::SIMDJSON_PADDING;
    if (scratch.size() < minLength) {
        scratch.resize(minLength * 2);
    }

    memcpy(scratch.data(), data.data(), data.length());
    std::string output;

    try {
        auto doc = parser.iterate((const char *)scratch.data(), data.length(), minLength);

        // event timestamp and event name
        uint64_t eventTimestamp = 0;
        try {
            eventTimestamp = doc["event_timestamp"].get_uint64_in_string() / 1000;
        } catch (std::exception &) {
        }

        if (!eventTimestamp) {
            eventTimestamp = doc["event_timestamp"].get_uint64() / 1000;
        }

        ss << "{\"_ts\":" << eventTimestamp << R"(,"event_name":")"
           << doc["event_name"].get_string() << "\"";

        ss << ",\"event_date\":" << converter.convertEpochToDate(eventTimestamp);

        int64_t sessionId = -1;
        int64_t sessionNumber = -1;

        // event params or user properties
        auto parseParams = [this, accountId, &doc, &ss, &sessionId,
                            &sessionNumber](const std::string &params, const std::string &scope) {
            for (auto param : doc[params].get_array()) {
                auto key = param["key"].get_string().value();
                if (!(key.find("firebase_screen_id") == 0 || key.find("ga_session_") == 0 ||
                      key.find("gclid") != std::string::npos || key.find("first_open_time") == 0 ||
                      key.find("user_id") == 0)) {
                    if (key == "PARAM") {
                        try {
                            auto stringValue = param["value"]["string_value"].get_string().value();
                            if (auto parsedParams = parsePARAM(stringValue);
                                parsedParams.size() >= 7) {
                                ss << ",\"" << key << "\":" << parsedParams;
                            }
                        } catch (std::exception &) {
                        }
                    } else {
                        if (key.find("level") != std::string::npos || reservedKeys.count(key)) {
                            ss << ",\"" << scope << "." << key << "\":";
                        } else {
                            ss << ",\"" << key << "\":";
                        }
                        bool ok = false;
                        try {
                            if (key.find("step") != std::string::npos ||
                                key.find("time") != std::string::npos ||
                                // only do these conversions for Wolffun, account 10039
                                (accountId == 10039 && (key.find("number") != std::string::npos ||
                                                        key.find("amount") != std::string::npos ||
                                                        key.find("price") != std::string::npos ||
                                                        key.find("count") != std::string::npos)) ||
                                key.find("level") != std::string::npos || key.ends_with("_n")) {
                                try {
                                    if (param["value"]["string_value"].is_string()) {
                                        ss << param["value"]["string_value"].get_int64_in_string();
                                    } else {
                                        ss << param["value"]["int_value"].get_int64();
                                    }
                                    ok = true;
                                } catch (std::exception &) {
                                }
                                if (!ok) {
                                    try {
                                        ss << param["value"]["string_value"].get_double_in_string();
                                        ok = true;
                                    } catch (std::exception &) {
                                    }
                                }
                            }

                            if (!ok) {
                                auto field = param["value"]["string_value"].value();
                                // Keep the quoted input before get_string() consumes the field.
                                auto rawToken = field.raw_json_token();
                                auto stringValue = field.get_string().value();
                                if (looks_like_json_object(stringValue)) {
                                    ss << stringValue;
                                } else {
                                    ss << simdjson::trim(rawToken);
                                }
                            }
                            ok = true;
                        } catch (std::exception &) {
                        }
                        if (!ok) {
                            try {
                                ss << param["value"]["int_value"].get_int64_in_string();
                                ok = true;
                            } catch (std::exception &) {
                            }
                        }
                        if (!ok) {
                            try {
                                ss << std::fixed << std::setprecision(12)
                                   << param["value"]["double_value"].get_double();
                                ok = true;
                            } catch (std::exception &) {
                            }
                        }
                        if (!ok) {
                            try {
                                ss << std::fixed << std::setprecision(12)
                                   << param["value"]["double_value"].get_double_in_string();
                                ok = true;
                            } catch (std::exception &) {
                            }
                        }
                        if (!ok) {
                            try {
                                ss << param["value"]["float_value"].get_double();
                                ok = true;
                            } catch (std::exception &) {
                            }
                        }
                        if (!ok) {
                            try {
                                ss << param["value"]["float_value"].get_double_in_string();
                                ok = true;
                            } catch (std::exception &) {
                            }
                        }
                        if (!ok) {
                            ss << "\"\"";
                        }
                    }
                }

                if (key == "ga_session_id") {
                    try {
                        if (param["value"]["int_value"].is_string()) {
                            sessionId = param["value"]["int_value"].get_int64_in_string();
                        } else {
                            sessionId = param["value"]["int_value"].get_int64();
                        }
                    } catch (std::exception &) {
                    }
                } else if (key == "ga_session_number") {
                    try {
                        if (param["value"]["int_value"].is_string()) {
                            sessionNumber = param["value"]["int_value"].get_int64_in_string();
                        } else {
                            sessionNumber = param["value"]["int_value"].get_int64();
                        }
                    } catch (std::exception &) {
                    }
                } else if (key.starts_with("firebase_exp_")) {
                    auto expVal = std::string{};
                    try {
                        expVal = param["value"]["string_value"].get_string().value();
                    } catch (std::exception &) {
                    }
                    if (!expVal.empty()) {
                        ss << R"(,"firebase_exp":")" << key << ":" << expVal << "\"";
                    }
                }
            }
        };

        parseParams("event_params", "ev_params");
        parseParams("user_properties", "user_props");

        auto eventValueInUsd = doc["event_value_in_usd"].get_double();
        if (eventValueInUsd.error() == simdjson::error_code::SUCCESS) {
            ss << ",\"event_value_in_usd\":" << std::fixed << std::setprecision(12)
               << eventValueInUsd;
        }

        try {
            auto userLtv = simdjson::to_json_string(doc["user_ltv"]).value();
            ss << ",\"user_ltv\":" << userLtv;
        } catch (std::exception &) {
        }

        std::string userId;
        std::string pseudoId;

        // user id
        try {
            userId = doc["user_id"].get_string().value();
            ss << ",\"user_id\":"
               << "\"" << userId << "\"";
        } catch (std::exception &) {
        }

        // user_pseudo_id
        try {
            pseudoId = doc["user_pseudo_id"].get_string().value();
            ss << ",\"user_pseudo_id\":"
               << "\"" << pseudoId << "\"";
        } catch (std::exception &) {
        }

        userPseudoId = pseudoId;

        std::string globalSessionId;

        // build global session id
        if (sessionId >= 0 && sessionNumber >= 0 && !pseudoId.empty()) {
            globalSessionId = "p:" + pseudoId + ":" + std::to_string(sessionId);
            ss << ",\"session_id\":"
               << "\"" << globalSessionId << "\"";
            ss << ",\"session_number\":" << sessionNumber;
        }

        // open app first time
        try {
            uint64_t firstTouchTs = std::numeric_limits<uint64_t>::max();
            if (doc["user_first_touch_timestamp"].is_string()) {
                firstTouchTs = doc["user_first_touch_timestamp"].get_uint64_in_string() / 1000;
            } else {
                firstTouchTs = doc["user_first_touch_timestamp"].get_uint64() / 1000;
            }
            if (eventTimestamp >= firstTouchTs) {
                auto eventDay = eventTimestamp / 1000 / 86400;
                auto firstTouchDay = firstTouchTs / 1000 / 86400;
                auto retentionDay = eventDay - firstTouchDay;
                auto installDayEpoch = firstTouchDay * 86400;
                ss << R"(,"install_day":)" << utils::getEpochStr(installDayEpoch, "%Y%m%d")
                   << ",\"retention_day\":" << retentionDay
                   << ",\"retention_hour\":" << (eventTimestamp - firstTouchTs) / 1000 / 60 / 60
                   << ",\"retention_minute\":" << (eventTimestamp - firstTouchTs) / 1000 / 60;
            }
        } catch (std::exception &) {
        }

        // device
        try {
            auto device = simdjson::to_json_string(doc["device"]).value();
            ss << ",\"device\":" << device;
        } catch (std::exception &) {
        }

        try {
            int64_t timezone_offset_secs = 0;
            if (doc["device"]["time_zone_offset_seconds"].is_string()) {
                timezone_offset_secs =
                    doc["device"]["time_zone_offset_seconds"].get_int64_in_string();
            } else {
                timezone_offset_secs = doc["device"]["time_zone_offset_seconds"].get_int64();
            }

            auto epochLocalTimeSecs = (int64_t(eventTimestamp) / 1000) + timezone_offset_secs;
            auto eventLocalHour = (epochLocalTimeSecs / 3600) % 24;
            auto eventLocalMinute = (epochLocalTimeSecs % 3600) / 60;
            auto eventLocalDayOfWeek = ((epochLocalTimeSecs / 86400) + 4) % 7;
            ss << ",\"event_local_hour\":" << eventLocalHour
               << ",\"event_local_hour_minute\":" << (eventLocalHour * 100 + eventLocalMinute)
               << ",\"event_local_day_of_week\":"
               << "\"" << daysOfWeek[eventLocalDayOfWeek] << "\"";
        } catch (std::exception &) {
        }

        // geo
        try {
            auto geo = simdjson::to_json_string(doc["geo"]).value();
            ss << ",\"geo\":" << geo;
        } catch (std::exception &) {
        }

        // app info
        try {
            auto appId = doc["app_info"]["id"].get_string().value();
            auto appVersion = doc["app_info"]["version"].get_string().value();
            ss << R"(,"app_id":")" << appId << R"(","app_version":")" << appVersion << "\"";
        } catch (std::exception &) {
        }

        // install_source also in app_info
        try {
            auto installSource = doc["app_info"]["install_source"].get_string().value();
            ss << R"(,"install_source":")" << installSource << "\"";
        } catch (std::exception &) {
        }

        // traffic
        try {
            auto traffic = simdjson::to_json_string(doc["traffic_source"]).value();
            ss << ",\"traffic\":" << traffic;
        } catch (std::exception &) {
        }

        // collected_traffic_source
        try {
            auto traffic = simdjson::to_json_string(doc["collected_traffic_source"]).value();
            ss << ",\"collected_traffic_source\":" << traffic;
        } catch (std::exception &) {
        }

        // session_traffic_source_last_click
        try {
            auto traffic = simdjson::to_json_string(doc["session_traffic_source_last_click"]).value();
            ss << ",\"session_traffic_source_last_click\":" << traffic;
        } catch (std::exception &) {
        }

        // platform
        try {
            auto stringValue = doc["platform"].get_string().value();
            ss << ",\"platform\":"
               << "\"" << stringValue << "\"";
        } catch (std::exception &) {
        }

        // items -> item_ids, item_names, item_categories, item_categories2
        try {
            auto items_field = doc["items"];

            // Skip if "items" is missing or null
            if (!items_field.is_null()) {
                auto items = items_field.get_array();

                std::string itemIds;
                std::string itemNames;
                std::string itemCategories;
                std::string itemCategories2;

                bool first = true;

                auto appendItem = [&](const std::string &id, const std::string &name,
                                      const std::string &cat, const std::string &cat2) {
                    // Skip items that have no useful data at all
                    if (id.empty() && name.empty() && cat.empty() && cat2.empty()) {
                        return;
                    }

                    if (!first) {
                        itemIds.push_back(',');
                        itemNames.push_back(',');
                        itemCategories.push_back(',');
                        itemCategories2.push_back(',');
                    }
                    first = false;

                    itemIds += id;
                    itemNames += name;
                    itemCategories += cat;
                    itemCategories2 += cat2;
                };

                for (auto item : items) {
                    std::string id;
                    std::string name;
                    std::string cat;
                    std::string cat2;

                    try {
                        id = std::string(item["item_id"].get_string().value());
                    } catch (std::exception &) {
                    }

                    try {
                        name = std::string(item["item_name"].get_string().value());
                    } catch (std::exception &) {
                    }

                    try {
                        cat = std::string(item["item_category"].get_string().value());
                    } catch (std::exception &) {
                    }

                    try {
                        cat2 = std::string(item["item_category2"].get_string().value());
                    } catch (std::exception &) {
                    }

                    appendItem(id, name, cat, cat2);
                }

                // Only emit keys if we actually collected at least one item
                if (!itemIds.empty()) {
                    ss << R"(,"item_ids":")" << itemIds << "\"";
                    ss << R"(,"item_names":")" << itemNames << "\"";
                    ss << R"(,"item_categories":")" << itemCategories << "\"";
                    ss << R"(,"item_categories2":")" << itemCategories2 << "\"";
                }
            }
        } catch (std::exception &) {
            // swallow parsing errors for "items" to keep behavior consistent
        }

        ss << "}\n";
        output = ss.str();
    } catch (std::exception &e) {
        succeeded = false;
    }

    // reset string stream for next use
    ss.clear();
    ss.str("");

    return {output, succeeded};
}
