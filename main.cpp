#include "pipeline.h"
#include "games.h"
#include <charconv>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <spawn.h>
#include <syncstream>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;

struct WorkDir {
    fs::path path;
    WorkDir() {
        auto pattern = (fs::temp_directory_path() / "firebase-shard-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::system_error(errno, std::generic_category(), "mkdtemp");
        path = pattern;
    }
    ~WorkDir() {
        std::error_code error;
        fs::remove_all(path, error);
        if (error) std::cerr << "Temporary directory cleanup: " << error.message() << '\n';
    }
};

// Other shards may already have active workers. Spawn subprocesses with posix_spawnp.
void run(std::string_view operation, std::vector<std::string> args, const fs::path &output) {
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    posix_spawn_file_actions_t actions;
    int error = posix_spawn_file_actions_init(&actions);
    if (error) throw std::system_error(error, std::generic_category(), "spawn actions");
    error = posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, output.c_str(),
                                             O_CREAT | O_EXCL | O_WRONLY, 0600);
    pid_t pid;
    if (!error) error = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    if (error) throw std::system_error(error, std::generic_category(), args.front());
    int status;
    rusage usage{};
    while (wait4(pid, &status, 0, &usage) < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "wait4");
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        throw std::runtime_error(std::string(operation) + " failed");
    std::osyncstream(std::cout) << "child=" << operation << " peak_rss_kib=" << usage.ru_maxrss << '\n';
}

// RUSAGE_CHILDREN includes the completed download and gzip subprocesses.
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

int main(int argc, char **argv) try {
    const char *help =
        "firebase-big-uploader GAME YYYY-MM-DD SHARD.gz [MORE.gz ...] [WORKERS_PER_FILE]\n"
        "firebase-big-uploader GAME --local-gz PATH [MORE.gz ...] [WORKERS_PER_FILE]\n";
    if (argc == 2 && std::string(argv[1]) == "--help") { std::cout << help; return 0; }
    if (argc < 4) throw std::runtime_error(help);
    unsigned workers = 8;
    int inputEnd = argc;
    if (argc > 4 && !std::string_view(argv[argc - 1]).ends_with(".gz")) {
        std::string_view arg(argv[--inputEnd]);
        auto [pos, err] = std::from_chars(arg.data(), arg.data() + arg.size(), workers);
        if (err != std::errc{} || pos != arg.data() + arg.size() || workers == 0)
            throw std::runtime_error("WORKERS must be a positive integer");
    }
    const Game *game = nullptr;
    for (const auto &candidate : games) if (candidate.name == argv[1]) game = &candidate;
    if (!game) throw std::runtime_error("Unknown game");
    auto start = Clock::now();
    const double initialCpu = cpuSeconds(RUSAGE_SELF);
    WorkDir work;
    bool local = std::string_view(argv[2]) == "--local-gz";
    if (!local) {
        if (!validDate(argv[2])) throw std::runtime_error("Expected YYYY-MM-DD");
        const char *credential = std::getenv(game->credentialEnv.c_str());
        if (!credential || !*credential) credential = game->credentialPath.c_str();
        if (!fs::is_regular_file(credential))
            throw std::runtime_error("Missing service-account file. Configure " + game->credentialPath + " or " + game->credentialEnv);
        if (setenv("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", credential, 1) < 0)
            throw std::system_error(errno, std::generic_category(), "setenv");
    }
    std::vector<Shard> shards;
    for (int i = 3; i < inputEnd; ++i) {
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
            source = "gs://" + game->bucket + "/" + argv[2] + "/" + game->dataset + "/" + name;
        }
        for (const auto &previous : shards) {
            if (source == previous.source || (local && fs::equivalent(source, previous.source)))
                throw std::runtime_error("Duplicate shard");
        }
        shards.push_back({source, work.path / (std::to_string(i) + ".jsonl")});
    }

    processShards(shards, game->account, workers, start, [&](const Shard &shard) {
        const auto preparing = Clock::now();
        if (local) {
            run("gzip", {"gzip", "-dc", "--", shard.source}, shard.jsonl);
        } else {
            run("gcs_stream", {"bash", "-o", "pipefail", "-c",
                               "gcloud storage cp --quiet --do-not-decompress \"$1\" - | gzip -dc",
                               "gcs-stream", shard.source}, shard.jsonl);
        }
        const auto ready = Clock::now();
        std::osyncstream(std::cout) << std::fixed << std::setprecision(6)
            << "source=" << shard.source
            << " prepare_start_offset_s=" << std::chrono::duration<double>(preparing - start).count()
            << " prepare_s=" << std::chrono::duration<double>(ready - preparing).count()
            << " jsonl_ready_offset_s=" << std::chrono::duration<double>(ready - start).count()
            << " input_bytes=" << fs::file_size(shard.jsonl)
            << " workers=" << workers << '\n';
    });
    reportMemory("end");
    const double wall = elapsed(start);
    const double cpu = cpuSeconds(RUSAGE_SELF) - initialCpu + cpuSeconds(RUSAGE_CHILDREN);
    std::cout << "cpu_s=" << cpu << " average_cpus=" << cpu / wall << '\n';
    std::cout << "total_s=" << wall << '\n';
    return 0;
} catch (const std::exception &e) {
    std::cerr << "Error: " << e.what() << '\n';
    return 1;
}
