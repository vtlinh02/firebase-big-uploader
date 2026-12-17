#include "tracking.h"
#include "python_helper.h"

#include <array>
#include <cerrno>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <sys/mman.h>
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
    if (runPythonHelper("tracking.py", {mode, folder.c_str()}, fileno(channel), childFd) != 0)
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
