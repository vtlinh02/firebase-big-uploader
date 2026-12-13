#include "pipeline.h"
#include "failure_log.h"
#include "games.h"
#include "gcs.h"
#include "s3.h"
#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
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

bool validDate(const std::string &s) {
    if (s.size() != 10 || s[4] != '-' || s[7] != '-') return false;
    for (size_t i = 0; i < s.size(); ++i)
        if (i != 4 && i != 7 && (s[i] < '0' || s[i] > '9')) return false;
    using namespace std::chrono;
    return (year(std::stoi(s.substr(0, 4))) / std::stoi(s.substr(5, 2)) / std::stoi(s.substr(8, 2))).ok();
}

std::string successMarkerKey(const std::string &accountProjectDate) {
    std::random_device random;
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    std::ostringstream prefix;
    prefix << "firebase-big-uploader-runs/" << accountProjectDate << '/'
           << std::chrono::duration_cast<std::chrono::milliseconds>(now).count()
           << std::hex << '-' << random() << '-' << random() << "/_SUCCESS";
    return prefix.str();
}

std::string_view trim(std::string_view text) {
    const auto start = text.find_first_not_of(" \t\r");
    if (start == std::string_view::npos) return {};
    return text.substr(start, text.find_last_not_of(" \t\r") - start + 1);
}

std::string s3Bucket() {
    std::string bucket;
    if (const char *env = std::getenv("S3_BUCKET"); env && *env) {
        bucket = env;
    } else {
        std::ifstream dotenv(".env");
        std::string line;
        while (std::getline(dotenv, line)) {
            auto text = std::string_view(line);
            text = text.substr(0, text.find('#'));
            const auto equals = text.find('=');
            if (equals == std::string_view::npos || trim(text.substr(0, equals)) != "S3_BUCKET") continue;
            auto value = trim(text.substr(equals + 1));
            if (value.size() >= 2 && (value.front() == '\'' || value.front() == '"') && value.front() == value.back())
                value = value.substr(1, value.size() - 2);
            bucket = value;
        }
    }
    if (bucket.empty()) throw std::runtime_error("Set S3_BUCKET in .env or the environment before uploading");
    constexpr std::string_view lettersAndDigits = "abcdefghijklmnopqrstuvwxyz0123456789";
    if (bucket.size() < 3 || bucket.size() > 63 || bucket.find("..") != std::string::npos ||
        bucket.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789.-") != std::string::npos ||
        lettersAndDigits.find(bucket.front()) == std::string_view::npos ||
        lettersAndDigits.find(bucket.back()) == std::string_view::npos)
        throw std::runtime_error("S3_BUCKET must be a bucket name");
    return bucket;
}

int run(int argc, char **argv, FailureLog &failures) {
    const char *help =
        "firebase-big-uploader GAME YYYY-MM-DD\n"
        "firebase-big-uploader GAME YYYY-MM-DD --list\n"
        "firebase-big-uploader GAME YYYY-MM-DD --upload SHARD.gz [MORE.gz ...]\n"
        "firebase-big-uploader GAME YYYY-MM-DD SHARD.gz [MORE.gz ...]\n"
        "firebase-big-uploader GAME --local-gz PATH [MORE.gz ...]\n";
    if (argc == 2 && std::string(argv[1]) == "--help") { std::cout << help; return 0; }
    if (argc < 3) throw std::runtime_error(help);
    const Game *game = nullptr;
    for (const auto &candidate : games) if (candidate.name == argv[1]) game = &candidate;
    if (!game) throw std::runtime_error("Unknown game");
    auto start = Clock::now();
    const double initialCpu = cpuSeconds(RUSAGE_SELF);
    const bool local = std::string_view(argv[2]) == "--local-gz";
    const std::string_view mode = argc > 3 ? argv[3] : "";
    const bool listOnly = !local && mode == "--list";
    const bool upload = !local && (argc == 3 || mode == "--upload");
    if ((local && argc == 3) || (listOnly && argc != 4) || (upload && mode == "--upload" && argc == 4))
        throw std::runtime_error(help);
    const std::string bucket = upload ? s3Bucket() : "";
    if (!local) {
        if (!validDate(argv[2])) throw std::runtime_error("Expected YYYY-MM-DD");
        const char *credential = std::getenv(game->credentialEnv.c_str());
        if (!credential || !*credential) credential = game->credentialPath.c_str();
        if (!fs::is_regular_file(credential))
            throw std::runtime_error("Missing service-account file. Configure " + game->credentialPath + " or " + game->credentialEnv);
        if (setenv("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", credential, 1) < 0)
            throw std::system_error(errno, std::generic_category(), "setenv");
    }
    GcsClient gcs;
    const std::string prefix = local ? "" : std::string(argv[2]) + "/" + game->dataset + "/";
    const auto discovered = upload || listOnly ? gcs.listShards(game->bucket, prefix) : std::vector<std::string>{};
    if (listOnly) {
        for (const auto &source : discovered) std::cout << source << '\n';
        return 0;
    }
    std::vector<std::string> shards;
    if (upload && argc == 3) shards = discovered;
    for (int i = upload ? 4 : 3; i < argc; ++i) {
        std::string name = argv[i];
        std::string source;
        if (local) {
            const auto archive = fs::canonical(name);
            if (!fs::is_regular_file(archive)) throw std::runtime_error("Missing input archive");
            source = archive.string();
        } else {
            if (name.size() != 22 || !name.starts_with("events_") || !name.ends_with(".gz") ||
                name.substr(7,12).find_first_not_of("0123456789") != std::string::npos)
                throw std::runtime_error("Expected events_<12 digits>.gz");
            source = "gs://" + game->bucket + "/" + prefix + name;
            if (upload && !std::binary_search(discovered.begin(), discovered.end(), source))
                throw std::runtime_error("Requested shard is missing from GCS listing: " + name);
        }
        for (const auto &previous : shards) {
            if (source == previous || (local && fs::equivalent(source, previous)))
                throw std::runtime_error("Duplicate shard");
        }
        shards.push_back(std::move(source));
    }
    if (shards.empty()) throw std::runtime_error("No matching event shards in GCS");

    std::unique_ptr<S3Uploads> output;
    UploadBatch send;
    if (upload) {
        const auto accountProjectDate = std::to_string(game->account) + "/" + game->dataset + "/" + argv[2];
        const auto destination = "incoming/" + accountProjectDate;
        auto marker = successMarkerKey(accountProjectDate);
        failures.s3Run = "s3://" + bucket + "/" + destination + "/";
        failures.s3SuccessMarker = "s3://" + bucket + "/" + marker;
        output = std::make_unique<S3Uploads>(bucket, "eu-west-1", destination, std::move(marker));
        send = [&](size_t partition, std::unique_ptr<char[]> bytes, size_t size) {
            output->submit(partition, std::move(bytes), size);
        };
    }
    processShards(shards, game->account, start, [&](const std::string &source, ShardProgress &progress,
                                                  const StreamConsumer &consume) {
        if (local) {
            streamLocal(source, progress, consume);
        } else {
            gcs.stream(source, progress, consume);
        }
    }, failures, send);
    if (output) output->finish();
    reportMemory("end");
    const double wall = elapsed(start);
    const double cpu = cpuSeconds(RUSAGE_SELF) - initialCpu + cpuSeconds(RUSAGE_CHILDREN);
    std::cout << "cpu_s=" << cpu << " average_cpus=" << cpu / wall << '\n';
    std::cout << "total_s=" << wall << '\n';
    return 0;
}

int main(int argc, char **argv) {
    FailureLog failures;
    try {
        return run(argc, argv, failures);
    } catch (const std::exception &e) {
        failures.record(e.what());
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    } catch (...) {
        failures.record("Unknown run error");
        std::cerr << "Error: Unknown run error\n";
        return 1;
    }
}
