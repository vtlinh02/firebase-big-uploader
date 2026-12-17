#include "pipeline.h"
#include "failure_log.h"
#include "games.h"
#include "gcs.h"
#include "python_helper.h"
#include "s3.h"
#include "tracking.h"
#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <sys/resource.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace fs = std::filesystem;

void streamLocal(const std::string &source, ShardProgress &progress, const StreamConsumer &consume) {
    int fd = open(source.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open gzip archive");
    try {
        consume([fd, &progress](void *buffer, size_t capacity) {
            ssize_t count;
            do {
                count = read(fd, buffer, capacity);
            } while (count < 0 && errno == EINTR);
            if (count < 0) throw std::system_error(errno, std::generic_category(), "read gzip archive");
            progress.compressedReceived += static_cast<size_t>(count);
            return static_cast<size_t>(count);
        });
    } catch (...) {
        close(fd);
        throw;
    }
    close(fd);
}

// RUSAGE_CHILDREN includes the completed download subprocesses.
double cpuSeconds(int who) {
    rusage usage{};
    if (getrusage(who, &usage) != 0)
        throw std::system_error(errno, std::generic_category(), "getrusage");
    return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
}

std::optional<std::chrono::sys_days> parseDate(const std::string &s) {
    if (s.size() != 10 || s[4] != '-' || s[7] != '-') return std::nullopt;
    for (size_t i = 0; i < s.size(); ++i)
        if (i != 4 && i != 7 && (s[i] < '0' || s[i] > '9')) return std::nullopt;
    using namespace std::chrono;
    const auto date = year(std::stoi(s.substr(0, 4))) / std::stoi(s.substr(5, 2)) / std::stoi(s.substr(8, 2));
    if (!date.ok()) return std::nullopt;
    return sys_days{date};
}

std::string formatDate(std::chrono::sys_days day) {
    const std::chrono::year_month_day date{day};
    char text[16];
    std::snprintf(text, sizeof(text), "%04d-%02u-%02u", int(date.year()),
                  unsigned(date.month()), unsigned(date.day()));
    return text;
}

std::string_view trim(std::string_view text) {
    const auto start = text.find_first_not_of(" \t\r");
    if (start == std::string_view::npos) return {};
    return text.substr(start, text.find_last_not_of(" \t\r") - start + 1);
}

std::string setting(const char *name) {
    if (const char *env = std::getenv(name); env && *env) return env;
    std::ifstream dotenv(".env");
    std::string line, result;
    while (std::getline(dotenv, line)) {
        auto text = std::string_view(line);
        text = text.substr(0, text.find('#'));
        const auto equals = text.find('=');
        if (equals == std::string_view::npos || trim(text.substr(0, equals)) != name) continue;
        auto value = trim(text.substr(equals + 1));
        if (value.size() >= 2 && (value.front() == '\'' || value.front() == '"') && value.front() == value.back())
            value = value.substr(1, value.size() - 2);
        result = value;
    }
    return result;
}

std::string s3Bucket() {
    auto bucket = setting("S3_BUCKET");
    if (bucket.empty()) throw std::runtime_error("Set S3_BUCKET in .env or the environment before uploading");
    constexpr std::string_view lettersAndDigits = "abcdefghijklmnopqrstuvwxyz0123456789";
    if (bucket.size() < 3 || bucket.size() > 63 || bucket.find("..") != std::string::npos ||
        bucket.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789.-") != std::string::npos ||
        lettersAndDigits.find(bucket.front()) == std::string_view::npos ||
        lettersAndDigits.find(bucket.back()) == std::string_view::npos)
        throw std::runtime_error("S3_BUCKET must be a bucket name");
    return bucket;
}

enum class Mode { Local, List, DryRun, Upload };

std::vector<std::string> exportMissingShards(GcsClient &gcs, const Game &game,
                                            const std::string &date, const std::string &gcsBucket,
                                            const std::string &prefix) {
    if (game.dataset_id.empty())
        throw std::runtime_error("BigQuery export requires dataset_id");

    auto tableDate = date;
    std::erase(tableDate, '-');
    const auto table = game.project_id + "." + game.dataset_id + ".events_intraday_" + tableDate;
    const auto destination = "gs://" + gcsBucket + "/" + prefix + "events_*.gz";
    constexpr int DaySkipped = 3; // Exit status from export_bigquery.py.
    std::cout << std::flush;
    const int status = runPythonHelper("export_bigquery.py",
        {"--", game.dataset.c_str(), date.c_str(), game.project_id.c_str(), table.c_str(),
         destination.c_str(), game.creds_path.c_str()});
    if (status == DaySkipped) return {};
    if (status != 0)
        throw std::runtime_error("BigQuery export failed for " + table + " (helper exit " +
                                 std::to_string(status) + ")");

    std::vector<std::string> shards;
    try {
        shards = gcs.listShards(gcsBucket, prefix);
    } catch (const std::exception &error) {
        throw std::runtime_error("GCS listing after BigQuery export failed for " + table + ": " + error.what());
    }
    if (shards.empty())
        std::cerr << "day_skipped=bigquery_export_no_shards dataset=" << game.dataset
                  << " date=" << date << " table=" << table << '\n';
    return shards;
}

void runDay(const Game &game, const std::string &date, Mode mode, std::span<char *> requested,
            const std::string &bucket, FailureLog &failures, bool scheduled = false) {
    failures.dataset = game.dataset;
    failures.date = date;
    failures.s3Run.clear();
    failures.mergedLog.clear();
    const auto start = Clock::now();
    const double initialCpu = cpuSeconds(RUSAGE_SELF);
    const double initialChildCpu = cpuSeconds(RUSAGE_CHILDREN);
    const bool local = mode == Mode::Local;
    const bool listOnly = mode == Mode::List;
    const bool upload = mode == Mode::Upload;
    if (scheduled) std::cout << "dataset=" << game.dataset << " date=" << date << '\n';
    if (!local) {
        if (game.project_id.empty()) throw std::runtime_error("GCS requires project_id");
        if (!fs::is_regular_file(game.creds_path))
            throw std::runtime_error("Missing service-account file " + game.creds_path);
        if (setenv("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", game.creds_path.c_str(), 1) < 0)
            throw std::system_error(errno, std::generic_category(), "setenv");
    }
    GcsClient gcs;
    const std::string gcsBucket = local ? "" : "export-data-buckets-" + game.project_id;
    const std::string prefix = local ? "" : date + "/" + game.dataset + "/";
    auto discovered = upload || listOnly ? gcs.listShards(gcsBucket, prefix) : std::vector<std::string>{};
    if (listOnly) {
        for (const auto &source : discovered) std::cout << source << '\n';
        return;
    }
    const auto tracking = upload ? setting("FIREBASE_TRACKING") : "";
    if (!tracking.empty() && tracking != "read" && tracking != "write")
        throw std::runtime_error("FIREBASE_TRACKING must be read or write");
    const bool writeTracking = tracking == "write";

    if (upload && requested.empty() && discovered.empty()) {
        discovered = exportMissingShards(gcs, game, date, gcsBucket, prefix);
        if (discovered.empty()) return;
    }
    std::vector<std::string> shards;
    if (upload && requested.empty()) shards = std::move(discovered);
    for (const char *arg : requested) {
        const std::string name = arg;
        std::string source;
        if (local) {
            const auto archive = fs::canonical(name);
            if (!fs::is_regular_file(archive)) throw std::runtime_error("Missing input archive");
            source = archive.string();
        } else {
            if (name.size() != 22 || !name.starts_with("events_") || !name.ends_with(".gz") ||
                name.substr(7,12).find_first_not_of("0123456789") != std::string::npos)
                throw std::runtime_error("Expected events_<12 digits>.gz");
            source = "gs://" + gcsBucket + "/" + prefix + name;
            if (upload && !std::binary_search(discovered.begin(), discovered.end(), source))
                throw std::runtime_error("Requested shard is missing from GCS listing: " + name);
        }
        for (const auto &previous : shards) {
            if (source == previous || (local && fs::equivalent(source, previous)))
                throw std::runtime_error("Duplicate shard");
        }
        shards.push_back(std::move(source));
    }

    std::string trackingFolder;
    std::unique_ptr<S3Uploads> output;
    UploadBatch send;
    if (upload) {
        trackingFolder = gcsBucket + "/" + prefix;
        const auto imported = listTrackedShards(trackingFolder);
        const auto candidates = shards.size();
        const auto skipped = std::erase_if(shards, [&](const auto &source) {
            return imported.contains(source.substr(source.rfind('/') + 1));
        });
        std::cout << "tracking_mode=" << (writeTracking ? "write" : "read")
                  << " tracking_candidates=" << candidates << " tracking_skipped=" << skipped
                  << " tracking_to_process=" << shards.size() << '\n';
        if (shards.empty()) return;

        const auto accountProjectDate = std::to_string(game.account) + "/" + game.dataset + "/" + date;
        const auto destination = "incoming/" + accountProjectDate;
        failures.s3Run = "s3://" + bucket + "/" + destination + "/";
        output = std::make_unique<S3Uploads>(bucket, "eu-west-1", destination);
        send = [&](size_t partition, std::unique_ptr<char[]> bytes, size_t size) {
            output->submit(partition, std::move(bytes), size);
        };
    }
    processShards(shards, game.account, start, [&](const std::string &source, ShardProgress &progress,
                                                  const StreamConsumer &consume) {
        if (local) {
            streamLocal(source, progress, consume);
        } else {
            gcs.stream(source, progress, consume);
        }
    }, failures, send);
    if (output) output->finish();
    if (writeTracking) {
        std::cout << std::flush;
        writeTrackedShards(trackingFolder, shards);
    }
    reportMemory("end");
    const double wall = elapsed(start);
    const double cpu = (cpuSeconds(RUSAGE_SELF) - initialCpu) + (cpuSeconds(RUSAGE_CHILDREN) - initialChildCpu);
    std::cout << "cpu_s=" << cpu << " average_cpus=" << cpu / wall << '\n';
    std::cout << "total_s=" << wall << '\n';
}

void runConfigured(FailureLog &failures) {
    struct DateRange {
        const Game &game;
        std::chrono::sys_days first, last;
    };
    std::vector<DateRange> schedule;
    for (const auto &game : games) {
        const auto first = parseDate(game.startDate);
        const auto last = parseDate(game.endDate);
        if (!first || !last || *first > *last)
            throw std::runtime_error("Invalid date range for " + game.dataset + " (" +
                                     game.startDate + " through " + game.endDate + ")");
        schedule.push_back({game, *first, *last});
    }
    if (schedule.empty()) {
        std::cout << "No games configured\n";
        return;
    }
    const auto bucket = s3Bucket();
    for (const auto &[game, first, last] : schedule) {
        for (auto day = first; day <= last; day += std::chrono::days{1})
            runDay(game, formatDate(day), Mode::Upload, {}, bucket, failures, true);
    }
}

int run(int argc, char **argv, FailureLog &failures) {
    const char *help =
        "firebase-big-uploader  (run games.h schedule)\n"
        "firebase-big-uploader DATASET YYYY-MM-DD\n"
        "firebase-big-uploader DATASET YYYY-MM-DD --list\n"
        "firebase-big-uploader DATASET YYYY-MM-DD --upload SHARD.gz [MORE.gz ...]\n"
        "firebase-big-uploader DATASET YYYY-MM-DD SHARD.gz [MORE.gz ...]\n"
        "firebase-big-uploader DATASET --local-gz PATH [MORE.gz ...]\n";
    if (argc == 1) {
        runConfigured(failures);
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--help") { std::cout << help; return 0; }
    if (argc < 3) throw std::runtime_error(help);
    const std::string_view selector = argv[1];
    const Game *game = nullptr;
    for (const auto &candidate : games) {
        if (candidate.dataset != selector) continue;
        if (game) throw std::runtime_error("Ambiguous dataset");
        game = &candidate;
    }
    if (!game) throw std::runtime_error("Unknown dataset");
    const bool local = std::string_view(argv[2]) == "--local-gz";
    const std::string date = local ? "" : argv[2];
    const std::string_view flag = argc > 3 ? argv[3] : "";
    const bool listOnly = !local && flag == "--list";
    const bool explicitUpload = !local && flag == "--upload";
    const bool upload = !local && (argc == 3 || explicitUpload);
    if ((local && argc == 3) || (listOnly && argc != 4) || (explicitUpload && argc == 4))
        throw std::runtime_error(help);
    const auto bucket = upload ? s3Bucket() : "";
    if (!local && !parseDate(date)) throw std::runtime_error("Expected YYYY-MM-DD");
    auto mode = Mode::DryRun;
    if (local) mode = Mode::Local;
    if (listOnly) mode = Mode::List;
    if (upload) mode = Mode::Upload;
    const int firstShard = listOnly || explicitUpload ? 4 : 3;
    runDay(*game, date, mode, {argv + firstShard, static_cast<size_t>(argc - firstShard)}, bucket, failures);
    return 0;
}

int main(int argc, char **argv) {
    FailureLog failures;
    try {
        return run(argc, argv, failures);
    } catch (const std::exception &e) {
        failures.record(e.what());
        std::cerr << "Error";
        if (!failures.dataset.empty()) std::cerr << " [" << failures.dataset << ' ' << failures.date << ']';
        std::cerr << ": " << e.what() << '\n';
        return 1;
    } catch (...) {
        failures.record("Unknown run error");
        std::cerr << "Error: Unknown run error\n";
        return 1;
    }
}
