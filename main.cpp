#include "pipeline.h"
#include "games.h"
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fcntl.h>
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
#include <utility>
#include <vector>

namespace fs = std::filesystem;

// The downloader writes compressed bytes to its shard worker's pipe.
void streamGcs(const std::string &source, const StreamReader &consume) {
    std::vector<std::string> args{"gcloud", "storage", "cp", "--quiet", "--do-not-decompress", source, "-"};
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    int pipeFds[2];
    if (pipe2(pipeFds, O_CLOEXEC) != 0)
        throw std::system_error(errno, std::generic_category(), "pipe2");
    const auto [reader, writer] = pipeFds;
    posix_spawn_file_actions_t actions;
    int error = posix_spawn_file_actions_init(&actions);
    pid_t pid;
    if (!error) {
        error = posix_spawn_file_actions_addclose(&actions, reader);
        if (!error) error = posix_spawn_file_actions_adddup2(&actions, writer, STDOUT_FILENO);
        if (!error && writer != STDOUT_FILENO) error = posix_spawn_file_actions_addclose(&actions, writer);
        if (!error) error = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
    }
    close(writer);
    if (error) {
        close(reader);
        throw std::system_error(error, std::generic_category(), args.front());
    }

    std::exception_ptr readError;
    try {
        consume(reader);
    } catch (...) {
        readError = std::current_exception();
    }
    // Close before waiting so a writer blocked on a full pipe can exit on failure.
    close(reader);
    int status;
    rusage usage{};
    while (wait4(pid, &status, 0, &usage) < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "wait4");
    }
    if (readError) std::rethrow_exception(readError);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        throw std::runtime_error("gcloud download failed: " + source);
    std::osyncstream(std::cout) << "child=gcloud peak_rss_kib=" << usage.ru_maxrss << '\n';
}

void streamLocal(const std::string &source, const StreamReader &consume) {
    int fd = open(source.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open gzip archive");
    try {
        consume(fd);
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

int main(int argc, char **argv) try {
    const char *help =
        "firebase-big-uploader GAME YYYY-MM-DD SHARD.gz [MORE.gz ...]\n"
        "firebase-big-uploader GAME --local-gz PATH [MORE.gz ...]\n";
    if (argc == 2 && std::string(argv[1]) == "--help") { std::cout << help; return 0; }
    if (argc < 4) throw std::runtime_error(help);
    const Game *game = nullptr;
    for (const auto &candidate : games) if (candidate.name == argv[1]) game = &candidate;
    if (!game) throw std::runtime_error("Unknown game");
    auto start = Clock::now();
    const double initialCpu = cpuSeconds(RUSAGE_SELF);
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
    std::vector<std::string> shards;
    for (int i = 3; i < argc; ++i) {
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
            if (source == previous || (local && fs::equivalent(source, previous)))
                throw std::runtime_error("Duplicate shard");
        }
        shards.push_back(std::move(source));
    }

    processShards(shards, game->account, start, [&](const std::string &source, const StreamReader &consume) {
        if (local) {
            streamLocal(source, consume);
        } else {
            streamGcs(source, consume);
        }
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
