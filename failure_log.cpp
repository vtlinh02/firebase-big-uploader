#include "failure_log.h"
#include "pipeline.h"

#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <iostream>
#include <sstream>
#include <syncstream>
#include <system_error>
#include <unistd.h>

namespace {
void quote(std::ostream &out, std::string_view value) {
    constexpr char hex[] = "0123456789abcdef";
    out << '"';
    for (unsigned char c : value) {
        if (c == '"' || c == '\\') out << '\\' << static_cast<char>(c);
        else if (c < 0x20) out << "\\u00" << hex[c >> 4] << hex[c & 15];
        else out << static_cast<char>(c);
    }
    out << '"';
}
}

void FailureLog::record(std::string_view error, std::string_view source,
                        const ShardProgress *progress) noexcept try {
    std::ostringstream out;
    out << "{\"stage\":";
    quote(out, progress ? progress->stage : "run");
    out << ",\"error\":";
    quote(out, error);
    if (!dataset.empty()) {
        out << ",\"dataset\":";
        quote(out, dataset);
    }
    if (!date.empty()) {
        out << ",\"date\":";
        quote(out, date);
    }
    if (progress) {
        out << ",\"source\":";
        quote(out, source);
        out << ",\"compressed_received_bytes\":" << progress->compressedReceived
            << ",\"retries\":" << progress->retries;
        if (progress->compressedConsumed)
            out << ",\"compressed_consumed_bytes\":" << *progress->compressedConsumed;
        if (progress->compressedSize)
            out << ",\"compressed_size_bytes\":" << *progress->compressedSize;
        if (!progress->generation.empty()) {
            out << ",\"generation\":";
            quote(out, progress->generation);
        }
    }
    if (!mergedLog.empty()) {
        out << ",\"merged_log\":";
        quote(out, mergedLog);
    }
    if (!s3Run.empty()) {
        out << ",\"s3_run\":";
        quote(out, s3Run);
    }
    out << "}\n";
    const auto line = out.str();

    std::lock_guard lock(mutex);
    if (!file) {
        char path[] = "failed-XXXXXX.jsonl";
        const int fd = mkostemps(path, 6, O_CLOEXEC);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "create failure log");
        file.reset(fdopen(fd, "w"));
        if (!file) {
            const auto error = errno;
            close(fd);
            throw std::system_error(error, std::generic_category(), "open failure log");
        }
        std::osyncstream(std::cerr) << "failure_log=" << path << '\n';
    }
    if (fputs(line.c_str(), file.get()) == EOF || fflush(file.get()) == EOF)
        throw std::system_error(errno, std::generic_category(), "write failure log");
} catch (const std::exception &loggingError) {
    std::fprintf(stderr, "Cannot write failure log: %s\n", loggingError.what());
} catch (...) {
    std::fputs("Cannot write failure log\n", stderr);
}
