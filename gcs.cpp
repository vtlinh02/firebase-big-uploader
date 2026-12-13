#include "gcs.h"
#include <simdjson.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cctype>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <iostream>
#include <optional>
#include <signal.h>
#include <spawn.h>
#include <stdexcept>
#include <string_view>
#include <syncstream>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>

namespace {
struct Fd {
    int value;
    ~Fd() { if (value >= 0) close(value); }
};

class ChildOutput {
    pid_t pid;
    FILE *output;

    int finish(bool cancel, rusage *usage = nullptr) {
        if (cancel) kill(pid, SIGTERM);
        fclose(output);
        const auto child = std::exchange(pid, -1);
        int status;
        while (wait4(child, &status, 0, usage) < 0) {
            if (errno == EINTR) continue;
            if (cancel) return -1;
            throw std::system_error(errno, std::generic_category(), "wait4");
        }
        return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    }

public:
    // Pass curl's Authorization header over stdin, outside the command line.
    explicit ChildOutput(std::vector<std::string> args, std::string_view input = {}) {
        std::vector<char *> argv;
        for (auto &arg : args) argv.push_back(arg.data());
        argv.push_back(nullptr);

        Fd inputFd{input.empty() ? -1 : memfd_create("curl-headers", MFD_CLOEXEC)};
        if (!input.empty()) {
            if (inputFd.value < 0) throw std::system_error(errno, std::generic_category(), "memfd_create");
            while (!input.empty()) {
                const ssize_t written = write(inputFd.value, input.data(), input.size());
                if (written < 0 && errno == EINTR) continue;
                if (written < 0) throw std::system_error(errno, std::generic_category(), "write curl headers");
                input.remove_prefix(static_cast<size_t>(written));
            }
            if (lseek(inputFd.value, 0, SEEK_SET) < 0)
                throw std::system_error(errno, std::generic_category(), "rewind curl headers");
        }

        int pipeFds[2];
        if (pipe2(pipeFds, O_CLOEXEC) < 0)
            throw std::system_error(errno, std::generic_category(), "pipe2");
        Fd reader{pipeFds[0]}, writer{pipeFds[1]};
        output = fdopen(reader.value, "r");
        if (!output) throw std::system_error(errno, std::generic_category(), "fdopen");
        reader.value = -1;

        posix_spawn_file_actions_t actions;
        int error = posix_spawn_file_actions_init(&actions);
        if (!error) {
            error = posix_spawn_file_actions_adddup2(&actions, writer.value, STDOUT_FILENO);
            if (!error && inputFd.value >= 0)
                error = posix_spawn_file_actions_adddup2(&actions, inputFd.value, STDIN_FILENO);
            if (!error) error = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
            posix_spawn_file_actions_destroy(&actions);
        }
        if (error) {
            fclose(output);
            throw std::system_error(error, std::generic_category(), args.front());
        }
    }

    ~ChildOutput() { if (pid >= 0) finish(true); }
    ChildOutput(const ChildOutput &) = delete;

    std::optional<std::string> line() {
        std::array<char, 8192> data;
        if (!fgets(data.data(), data.size(), output)) return std::nullopt;
        std::string line(data.data());
        if (!line.ends_with('\n')) {
            if (feof(output) || ferror(output)) return std::nullopt;
            throw std::runtime_error("Too long a line in downloader output");
        }
        line.pop_back();
        if (line.ends_with('\r')) line.pop_back();
        return line;
    }

    size_t read(void *buffer, size_t capacity) { return fread(buffer, 1, capacity, output); }
    int wait() { return finish(false); }
    int waitForCurl() {
        rusage usage{};
        const int status = finish(false, &usage);
        std::osyncstream(std::cout) << "child=curl peak_rss_kib=" << usage.ru_maxrss << '\n';
        return status;
    }
};

struct Response {
    int status;
    std::string generation, length, range;
};

uint64_t number(std::string_view value, const char *field) {
    uint64_t parsed = 0;
    const auto end = value.data() + value.size();
    const auto [last, error] = std::from_chars(value.data(), end, parsed);
    if (error != std::errc{} || last != end)
        throw std::runtime_error(std::string("Invalid or missing GCS ") + field);
    return parsed;
}

std::optional<Response> readResponse(ChildOutput &child) {
    for (;;) {
        const auto status = child.line();
        if (!status) return std::nullopt;
        const auto space = status->find(' ');
        if (!status->starts_with("HTTP/") || space == std::string::npos || status->size() < space + 4)
            throw std::runtime_error("Invalid GCS HTTP status line");
        Response response{static_cast<int>(number(std::string_view(*status).substr(space + 1, 3), "HTTP status")), {}, {}, {}};
        for (;;) {
            auto header = child.line();
            if (!header) return std::nullopt;
            if (header->empty()) break;
            const auto colon = header->find(':');
            if (colon == std::string::npos) throw std::runtime_error("Invalid GCS HTTP header");
            std::string key = header->substr(0, colon);
            for (auto &c : key) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            const auto first = header->find_first_not_of(" \t", colon + 1);
            if (first == std::string::npos) continue;
            const auto last = header->find_last_not_of(" \t");
            auto value = header->substr(first, last - first + 1);
            if (key == "x-goog-generation") response.generation = std::move(value);
            if (key == "content-length") response.length = std::move(value);
            if (key == "content-range") response.range = std::move(value);
        }
        if (response.status >= 200) return response;
    }
}

std::string escapeUrl(std::string_view value) {
    std::string encoded;
    constexpr std::string_view unreserved = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";
    constexpr char hex[] = "0123456789ABCDEF";
    for (unsigned char c : value) {
        if (unreserved.find(c) != std::string_view::npos) {
            encoded += static_cast<char>(c);
        } else {
            encoded += '%';
            encoded += hex[c >> 4];
            encoded += hex[c & 15];
        }
    }
    return encoded;
}

std::string mediaUrl(std::string_view source) {
    const auto slash = source.find('/', 5);
    return "https://storage.googleapis.com/storage/v1/b/" + std::string(source.substr(5, slash - 5)) +
        "/o/" + escapeUrl(source.substr(slash + 1)) + "?alt=media";
}

std::vector<std::string> curlArgs() {
    return {"curl", "--disable", "--silent", "--show-error", "--no-buffer", "--include",
        "--suppress-connect-headers", "--connect-timeout", "10", "--speed-limit", "1",
        "--speed-time", "30", "--header", "@-"};
}

bool retryableCurl(int status) {
    // Resolve, connect, HTTP/2, partial file, timeout, TLS handshake, empty reply and socket errors.
    return status == 5 || status == 6 || status == 7 || status == 16 || status == 18 ||
           status == 28 || status == 35 || status == 52 || status == 55 || status == 56 || status == 92;
}

bool retryableHttp(int status) {
    return status == 401 || status == 408 || status == 429 || status >= 500;
}
} // namespace

std::string GcsClient::token(const std::string &rejected) {
    std::lock_guard lock(tokenMutex);
    if (Clock::now() >= refreshAt || (!rejected.empty() && rejected == accessToken)) {
        ChildOutput child({"gcloud", "auth", "print-access-token", "--quiet"});
        auto line = child.line();
        if (child.wait() != 0 || !line || line->empty() || line->find_first_of(" \t\r") != std::string::npos)
            throw std::runtime_error("Cannot get GCS access token from gcloud");
        accessToken = std::move(*line);
        refreshAt = Clock::now() + std::chrono::minutes(45);
    }
    return accessToken;
}

std::vector<std::string> GcsClient::listShards(const std::string &bucket, const std::string &prefix) {
    const auto start = Clock::now();
    const auto url = "https://storage.googleapis.com/storage/v1/b/" + bucket +
        "/o?maxResults=1000&fields=nextPageToken%2Citems%28name%29&prefix=" + escapeUrl(prefix + "events_");
    std::vector<std::string> shards;
    std::string pageToken;
    size_t pages = 0;
    simdjson::dom::parser parser;
    do {
        std::string body, rejectedToken;
        const auto pageUrl = pageToken.empty() ? url : url + "&pageToken=" + escapeUrl(pageToken);
        for (unsigned retries = 0;; ++retries) {
            const auto bearer = token(rejectedToken);
            auto args = curlArgs();
            args.insert(args.end(), {"--max-time", "40", pageUrl});
            ChildOutput request(std::move(args), "Authorization: Bearer " + bearer + "\n");
            const auto response = readResponse(request);
            const int http = response ? response->status : 0;
            body.clear();
            std::array<char, 8192> buffer;
            while (const auto bytes = request.read(buffer.data(), buffer.size())) {
                if (body.size() + bytes > 8 * 1024 * 1024)
                    throw std::runtime_error("GCS listing response exceeds 8 MiB");
                body.append(buffer.data(), bytes);
            }
            const int status = request.waitForCurl();
            if (http == 200 && status == 0) break;
            const auto error = "GCS list failed for " + bucket + "/" + prefix + " (HTTP " +
                std::to_string(http) + ", curl exit " + std::to_string(status) + ")";
            if (retries == 4 || (!retryableHttp(http) && !retryableCurl(status)))
                throw std::runtime_error(error);
            if (http == 401) rejectedToken = bearer;
            std::this_thread::sleep_for(std::chrono::seconds(1U << retries));
        }
        const simdjson::dom::element page = parser.parse(body);
        auto items = page["items"];
        if (items.error() != simdjson::NO_SUCH_FIELD) {
            const simdjson::dom::array objects = items.get_array();
            for (const auto object : objects) {
                const std::string_view name = object["name"].get_string();
                if (!name.starts_with(prefix)) throw std::runtime_error("GCS returned an object outside the prefix");
                const auto file = name.substr(prefix.size());
                if (file.size() == 22 && file.starts_with("events_") && file.ends_with(".gz") &&
                    file.substr(7, 12).find_first_not_of("0123456789") == std::string_view::npos)
                    shards.push_back("gs://" + bucket + "/" + std::string(name));
            }
        }
        const auto next = page["nextPageToken"];
        const std::string_view tokenValue = next.error() == simdjson::NO_SUCH_FIELD ?
            std::string_view{} : next.get_string().value();
        if (!tokenValue.empty() && tokenValue == pageToken)
            throw std::runtime_error("GCS repeated the listing page token");
        pageToken = tokenValue;
        ++pages;
    } while (!pageToken.empty());
    std::sort(shards.begin(), shards.end());
    if (std::adjacent_find(shards.begin(), shards.end()) != shards.end())
        throw std::runtime_error("Duplicate shard in GCS listing");
    std::cout << "gcs_list_pages=" << pages << " gcs_list_shards=" << shards.size()
              << " gcs_list_s=" << elapsed(start) << '\n';
    return shards;
}

void GcsClient::stream(const std::string &source, ShardProgress &progress, const StreamConsumer &consume) {
    const auto url = mediaUrl(source);
    std::optional<ChildOutput> request;
    auto &received = progress.compressedReceived;
    auto &generation = progress.generation;
    auto &retries = progress.retries;
    uint64_t size = 0;
    std::string rejectedToken;
    bool done = false;

    auto retry = [&](const std::string &reason) {
        request.reset();
        if (retries == 4)
            throw std::runtime_error("GCS retries exhausted for " + source + ": " + reason);
        const auto delay = std::chrono::seconds(1U << retries++);
        std::osyncstream(std::cout) << "gcs_retry source=" << source << " compressed_offset=" << received
            << " retry=" << retries << " reason=" << reason << '\n';
        std::this_thread::sleep_for(delay);
    };

    // The consumer and its gzip decoder outlive every HTTP request for this object.
    consume([&](void *buffer, size_t capacity) -> size_t {
        while (!done) {
            if (!request) {
                const std::string bearer = token(rejectedToken);
                rejectedToken.clear();
                auto target = url;
                if (!generation.empty()) target += "&ifGenerationMatch=" + generation;
                auto args = curlArgs();
                args.insert(args.end(), {"--header", "Accept-Encoding: gzip"});
                if (received) {
                    args.push_back("--range");
                    args.push_back(std::to_string(received) + "-");
                }
                args.push_back(std::move(target));
                request.emplace(std::move(args), "Authorization: Bearer " + bearer + "\n");
                const auto response = readResponse(*request);
                if (!response) {
                    const int status = request->waitForCurl();
                    if (!retryableCurl(status) && status != 0)
                        throw std::runtime_error("GCS curl exit " + std::to_string(status) + ": " + source);
                    retry("connection closed before HTTP headers");
                    continue;
                }
                const auto status = response->status;
                if (retryableHttp(status)) {
                    if (status == 401) rejectedToken = bearer;
                    retry("HTTP " + std::to_string(status));
                    continue;
                }
                if (status != (received ? 206 : 200))
                    throw std::runtime_error("Unexpected GCS HTTP " + std::to_string(status) +
                                             " at offset " + std::to_string(received) + ": " + source);

                number(response->generation, "generation");
                if (generation.empty()) {
                    generation = response->generation;
                    size = number(response->length, "Content-Length");
                    progress.compressedSize = size;
                } else if (generation != response->generation) {
                    throw std::runtime_error("GCS generation changed: " + source);
                }
                if (received) {
                    const std::string expected = "bytes " + std::to_string(received) + "-" +
                        std::to_string(size - 1) + "/" + std::to_string(size);
                    if (response->range != expected)
                        throw std::runtime_error("Unexpected GCS Content-Range at offset " +
                                                 std::to_string(received) + ": " + source);
                }
                if (!response->length.empty() && number(response->length, "Content-Length") != size - received)
                    throw std::runtime_error("Unexpected GCS Content-Length: " + source);
            }

            const size_t bytes = request->read(buffer, capacity);
            if (bytes) {
                if (bytes > size - received) throw std::runtime_error("GCS sent too many bytes: " + source);
                received += bytes;
                return bytes;
            }
            const int status = request->waitForCurl();
            if (received < size && (status == 0 || retryableCurl(status))) {
                retry("incomplete download, curl exit " + std::to_string(status));
                continue;
            }
            if (status != 0) throw std::runtime_error("GCS curl exit " + std::to_string(status) + ": " + source);
            done = true;
        }
        return 0;
    });
}
