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

// Other shards may already have active workers. Use posix_spawnp without a shell.
void run(std::vector<std::string> args, const fs::path &output = {}) {
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    posix_spawn_file_actions_t actions;
    int error = posix_spawn_file_actions_init(&actions);
    if (error) throw std::system_error(error, std::generic_category(), "spawn actions");
    if (!output.empty())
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
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) throw std::runtime_error(args.front() + " failed");
    std::osyncstream(std::cout) << "child=" << args.front() << " peak_rss_kib=" << usage.ru_maxrss << '\n';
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
    unsigned workers = 1;
    int inputEnd = argc;
    if (argc > 4 && !std::string_view(argv[argc - 1]).ends_with(".gz")) {
        std::string_view arg(argv[--inputEnd]);
        auto [pos, err] = std::from_chars(arg.data(), arg.data() + arg.size(), workers);
        if (err != std::errc{} || pos != arg.data() + arg.size() || workers == 0)
            throw std::runtime_error("WORKERS must be a positive integer");
    }
    if (inputEnd - 3 > 12) throw std::runtime_error("Expected at most twelve shards");
    const Game *game = nullptr;
    for (const auto &candidate : games) if (candidate.name == argv[1]) game = &candidate;
    if (!game) throw std::runtime_error("Unknown game");
    auto start = Clock::now();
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
        fs::path archive;
        std::string source;
        if (local) {
            archive = fs::canonical(name);
            if (!fs::is_regular_file(archive)) throw std::runtime_error("Missing input archive");
            source = archive.string();
        } else {
            if (name.size() != 22 || !name.starts_with("events_") || !name.ends_with(".gz") ||
                name.substr(7,12).find_first_not_of("0123456789") != std::string::npos)
                throw std::runtime_error("Expected events_<12 digits>.gz");
            archive = work.path / name;
            source = "gs://" + game->bucket + "/" + argv[2] + "/" + game->dataset + "/" + name;
        }
        for (const auto &previous : shards) {
            if (source == previous.source || (local && fs::equivalent(archive, previous.archive)))
                throw std::runtime_error("Duplicate shard");
        }
        shards.push_back({source, archive, work.path / (std::to_string(i) + ".jsonl")});
    }

    processShards(shards, game->account, workers, [&](const Shard &shard) {
        const auto downloading = Clock::now();
        if (!local)
            run({"gcloud", "storage", "cp", "--quiet", "--do-not-decompress", shard.source, shard.archive.string()});
        const auto done = Clock::now();
        std::osyncstream(std::cout) << std::fixed << std::setprecision(6)
            << "download_source=" << shard.source
            << " start_offset_s=" << std::chrono::duration<double>(downloading - start).count()
            << " ready_offset_s=" << std::chrono::duration<double>(done - start).count()
            << " download_s=" << (local ? 0.0 : std::chrono::duration<double>(done - downloading).count())
            << " gzip_bytes=" << fs::file_size(shard.archive) << '\n';
    }, [&](const Shard &shard) {
        const auto decompressing = Clock::now();
        run({"gzip", "-dc", "--", shard.archive.string()}, shard.jsonl);
        const auto ready = Clock::now();
        std::osyncstream(std::cout) << std::fixed << std::setprecision(6)
            << "source=" << shard.source
            << " gunzip_start_offset_s=" << std::chrono::duration<double>(decompressing - start).count()
            << " gunzip_s=" << std::chrono::duration<double>(ready - decompressing).count()
            << " jsonl_ready_offset_s=" << std::chrono::duration<double>(ready - start).count()
            << " input_bytes=" << fs::file_size(shard.jsonl)
            << " workers=" << workers << '\n';
    });
    reportMemory("end");
    std::cout << "total_s=" << elapsed(start) << '\n';
    return 0;
} catch (const std::exception &e) {
    std::cerr << "Error: " << e.what() << '\n';
    return 1;
}
