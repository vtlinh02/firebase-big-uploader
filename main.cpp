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

// Run before starting workers. Arguments are passed to exec directly.
void run(std::vector<std::string> args, const fs::path &output = {}) {
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    auto pid = fork();
    if (pid < 0) throw std::system_error(errno, std::generic_category(), "fork");
    if (pid == 0) {
        if (!output.empty()) {
            int fd = open(output.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
            if (fd < 0 || dup2(fd, STDOUT_FILENO) < 0) { perror("output"); _exit(126); }
            if (fd != STDOUT_FILENO) close(fd);
        }
        execvp(argv[0], argv.data());
        perror(argv[0]);
        _exit(127);
    }
    int status;
    rusage usage{};
    while (wait4(pid, &status, 0, &usage) < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "wait4");
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) throw std::runtime_error(args.front() + " failed");
    std::cout << "child=" << args.front() << " peak_rss_kib=" << usage.ru_maxrss << '\n';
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
        "firebase-big-uploader GAME YYYY-MM-DD events_000000000004.gz [WORKERS]\n"
        "firebase-big-uploader GAME --local-gz PATH [WORKERS]\n";
    if (argc == 2 && std::string(argv[1]) == "--help") { std::cout << help; return 0; }
    if (argc != 4 && argc != 5) throw std::runtime_error(help);
    unsigned workers = 14;
    if (argc == 5) {
        std::string_view arg(argv[4]);
        auto [pos, err] = std::from_chars(arg.data(), arg.data() + arg.size(), workers);
        if (err != std::errc{} || pos != arg.data() + arg.size() || workers == 0)
            throw std::runtime_error("WORKERS must be a positive integer");
    }
    const Game *game = nullptr;
    for (const auto &candidate : games) if (candidate.name == argv[1]) game = &candidate;
    if (!game) throw std::runtime_error("Unknown game");
    auto start = Clock::now();
    WorkDir work;
    fs::path archive = argv[3];
    double download = 0;
    bool local = std::string_view(argv[2]) == "--local-gz";
    if (!local) {
        std::string day(argv[2]), shard(argv[3]);
        if (!validDate(day) || shard.size() != 22 || !shard.starts_with("events_") ||
            !shard.ends_with(".gz") || shard.substr(7,12).find_first_not_of("0123456789") != std::string::npos)
            throw std::runtime_error("Expected YYYY-MM-DD and events_<12 digits>.gz");
        const char *credential = std::getenv(game->credentialEnv.c_str());
        if (!credential || !*credential) credential = game->credentialPath.c_str();
        if (!fs::is_regular_file(credential))
            throw std::runtime_error("Missing service-account file. Configure " + game->credentialPath + " or " + game->credentialEnv);
        if (setenv("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", credential, 1) < 0)
            throw std::system_error(errno, std::generic_category(), "setenv");
        archive = work.path / shard;
        std::string uri = "gs://" + game->bucket + "/" + day + "/" + game->dataset + "/" + shard;
        std::cout << "source=" << uri << std::endl;
        auto downloading = Clock::now();
        run({"gcloud", "storage", "cp", "--quiet", "--do-not-decompress", uri, archive.string()});
        download = elapsed(downloading);
    }
    if (!fs::is_regular_file(archive)) throw std::runtime_error("Missing input archive");
    auto jsonl = work.path / "events.jsonl";
    auto decompressing = Clock::now();
    run({"gzip", "-dc", "--", archive.string()}, jsonl);
    std::cout << std::fixed << std::setprecision(4) << "source_mode=" << (local ? "local" : "gcs")
              << " download_s=" << download << " gunzip_s=" << elapsed(decompressing)
              << " gzip_bytes=" << fs::file_size(archive) << " input_bytes=" << fs::file_size(jsonl)
              << " workers=" << workers << std::endl;
    processJsonl(jsonl, game->account, workers);
    reportMemory("end");
    std::cout << "total_s=" << elapsed(start) << '\n';
    return 0;
} catch (const std::exception &e) {
    std::cerr << "Error: " << e.what() << '\n';
    return 1;
}
