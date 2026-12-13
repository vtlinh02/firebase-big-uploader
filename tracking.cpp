#include "tracking.h"

#include <array>
#include <cerrno>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <spawn.h>
#include <stdexcept>
#include <string_view>
#include <sys/mman.h>
#include <sys/wait.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace {
using Channel = std::unique_ptr<FILE, int (*)(FILE *)>;

Channel makeTrackingChannel() {
    const int fd = memfd_create("firebase-tracking", MFD_CLOEXEC);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "create tracking channel");
    FILE *stream = fdopen(fd, "w+");
    if (!stream) {
        const int error = errno;
        close(fd);
        throw std::system_error(error, std::generic_category(), "open tracking channel");
    }
    return Channel(stream, fclose);
}

void runTracking(const std::string &folder, const char *mode, FILE *channel, int childFd) {
    auto script = std::filesystem::read_symlink("/proc/self/exe").parent_path() / "tracking.py";
    const char *args[] = {"python3", script.c_str(), mode, folder.c_str(), nullptr};
    std::array<char *, 5> argv{};
    for (size_t i = 0; i < argv.size(); ++i) argv[i] = const_cast<char *>(args[i]);

    posix_spawn_file_actions_t actions;
    int error = posix_spawn_file_actions_init(&actions);
    pid_t pid;
    if (!error) {
        error = posix_spawn_file_actions_adddup2(&actions, fileno(channel), childFd);
        if (!error) error = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
    }
    if (error) throw std::system_error(error, std::generic_category(), "launch DynamoDB tracking helper");
    int status;
    while (waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "wait for tracking helper");
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        throw std::runtime_error(std::string("DynamoDB tracking ") + mode + " failed for " + folder);
}

void rewindChannel(FILE *channel) {
    if (fseek(channel, 0, SEEK_SET) != 0)
        throw std::system_error(errno, std::generic_category(), "rewind tracking channel");
}
} // namespace

std::unordered_set<std::string> listTrackedShards(const std::string &folder) {
    auto output = makeTrackingChannel();
    runTracking(folder, "query", output.get(), STDOUT_FILENO);
    rewindChannel(output.get());

    std::unordered_set<std::string> tracked;
    std::array<char, 2048> buffer;
    while (fgets(buffer.data(), buffer.size(), output.get())) {
        std::string name(buffer.data());
        if (!name.ends_with('\n')) throw std::runtime_error("Invalid tracking helper output");
        name.pop_back();
        tracked.insert(std::move(name));
    }
    if (ferror(output.get()))
        throw std::system_error(errno, std::generic_category(), "read tracking result");
    return tracked;
}

void writeTrackedShards(const std::string &folder, const std::vector<std::string> &shards) {
    auto input = makeTrackingChannel();
    for (const auto &source : shards) {
        const auto name = std::string_view(source).substr(source.rfind('/') + 1);
        if (fwrite(name.data(), 1, name.size(), input.get()) != name.size() || fputc('\n', input.get()) == EOF)
            throw std::system_error(errno, std::generic_category(), "write tracking input");
    }
    rewindChannel(input.get());
    runTracking(folder, "write", input.get(), STDIN_FILENO);
}
