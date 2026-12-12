#include "pipeline.h"
#include "FirebaseReformat.h"
#include <zstd.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <experimental/simd>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

namespace {
constexpr size_t PartitionCount = 50;
constexpr size_t BlockBytes = 1024 * 1024;
constexpr size_t BatchBytes = 210 * 1024 * 1024;

struct Mapping {
    size_t size;
    const char *data = nullptr;
    explicit Mapping(const std::filesystem::path &path) : size(std::filesystem::file_size(path)) {
        if (!size) return;
        int fd = open(path.c_str(), O_RDONLY);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "open JSONL");
        auto address = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
        int error = errno;
        close(fd);
        if (address == MAP_FAILED) throw std::system_error(error, std::generic_category(), "mmap");
        data = static_cast<const char *>(address);
    }
    ~Mapping() { if (data) munmap(const_cast<char *>(data), size); }
    Mapping(const Mapping &) = delete;
};

size_t partitionId(std::string_view id) {
    if (id.empty()) return 0;
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : id) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }
    return hash % PartitionCount;
}

struct Partition {
    std::string bytes;
    std::vector<size_t> ends; // Preserve event boundaries even if an event contains an embedded newline.
    void append(const std::string &row) {
        bytes.append(row);
        ends.push_back(bytes.size());
    }
};
struct Worker {
    std::array<Partition, PartitionCount> local;
    size_t rows = 0, failed = 0, missingId = 0;
};

template<class Fn>
void scanNewlines(const char *data, size_t start, size_t end, Fn onNewline) {
    namespace sx = std::experimental;
    using Bytes = sx::native_simd<char>;
    while (end - start >= Bytes::size()) {
        auto mask = Bytes(data + start, sx::element_aligned) == Bytes('\n');
        while (sx::any_of(mask)) {
            int lane = sx::find_first_set(mask);
            onNewline(start + lane);
            mask[lane] = false;
        }
        start += Bytes::size();
    }
    for (; start < end; ++start) if (data[start] == '\n') onNewline(start);
}

Worker convert(const char *data, size_t start, size_t end, int account) {
    Worker result;
    eventcore::FirebaseReformat formatter;
    simdjson::ondemand::parser parser;
    std::vector<int8_t> scratch;
    std::stringstream stream;
    std::string id;
    std::vector<std::pair<size_t, std::string>> formatted;
    size_t rowStart = start;
    auto convertRow = [&](size_t rowEnd) {
        // The formatter uses std::fixed for some fields. Start each event with
        // fresh stream formatting regardless of which worker handles it.
        stream.unsetf(std::ios_base::floatfield);
        stream.precision(6);
        auto [row, ok] = formatter.reformatRow(account, {data + rowStart, rowEnd - rowStart},
                                                scratch, parser, stream, id);
        rowStart = rowEnd + 1;
        ++result.rows;
        if (!ok) { ++result.failed; return; }
        if (row.size() > BatchBytes) throw std::runtime_error("Formatted event exceeds 210 MiB");
        result.missingId += id.empty();
        formatted.emplace_back(partitionId(id), std::move(row));
    };

    const long osPage = sysconf(_SC_PAGESIZE);
    if (osPage <= 0) throw std::runtime_error("Cannot determine mmap page size");
    // Only advise on whole OS pages inside this worker's byte range.
    size_t discardFrom = start + (osPage - start % osPage) % osPage;
    while (start < end) {
        size_t blockEnd = start + std::min(end - start, BlockBytes);
        if (blockEnd < end) {
            size_t aligned = blockEnd - blockEnd % osPage;
            size_t nextEnd = blockEnd + std::min(end - blockEnd, BlockBytes);
            // Advisory read-ahead. mmap on demand also works if the kernel declines the hint.
            madvise(const_cast<char *>(data + aligned), nextEnd - aligned, MADV_WILLNEED);
        }
        scanNewlines(data, start, blockEnd, convertRow);
        if (blockEnd == end && rowStart < end) convertRow(end);
        for (const auto &[partition, row] : formatted) result.local[partition].append(row);
        formatted.clear();
        // Keep the current block until the next one finishes. A row spanning
        // more than two blocks still needs its input back to rowStart.
        size_t consumed = blockEnd == end ? end : std::min(start, rowStart);
        size_t discardEnd = consumed - consumed % osPage;
        if (discardEnd > discardFrom) {
            if (madvise(const_cast<char *>(data + discardFrom), discardEnd - discardFrom,
                        MADV_DONTNEED) != 0)
                throw std::system_error(errno, std::generic_category(), "madvise(MADV_DONTNEED)");
            discardFrom = discardEnd;
        }
        start = blockEnd;
    }
    return result;
}

std::vector<Worker> readWorkers(const std::filesystem::path &path, int account, unsigned workers) {
    Mapping input(path);
    std::vector<std::future<Worker>> jobs;
    size_t start = 0;
    workers = static_cast<unsigned>(std::min<size_t>(workers, input.size));
    for (size_t i = 1; i <= workers && start < input.size; ++i) {
        size_t cut = (input.size / workers) * i + ((input.size % workers) * i) / workers;
        if (cut <= start) continue;
        if (cut < input.size && input.data[cut - 1] != '\n') {
            auto lf = static_cast<const char *>(memchr(input.data + cut, '\n', input.size - cut));
            cut = lf ? size_t(lf - input.data) + 1 : input.size;
        }
        jobs.push_back(std::async(std::launch::async, convert, input.data, start, cut, account));
        start = cut;
    }
    std::vector<Worker> result;
    for (auto &job : jobs) result.push_back(job.get());
    reportMemory("converted_mapped");
    return result;
}

struct Stats {
    size_t rows = 0, raw = 0, compressed = 0, batches = 0, copied = 0;
    size_t sampledRssKiB = 0;
    double compressionSeconds = 0;
};

void compressBatch(std::string_view batch, size_t rows, size_t id, Stats &stats) {
    auto start = Clock::now();
    size_t bound = ZSTD_compressBound(batch.size());
    auto dest = std::make_unique_for_overwrite<char[]>(bound);
    size_t size = ZSTD_compress(dest.get(), bound, batch.data(), batch.size(), 9);
    if (ZSTD_isError(size)) throw std::runtime_error(ZSTD_getErrorName(size));
    stats.compressionSeconds += elapsed(start);
    std::ifstream statm("/proc/self/statm");
    size_t virtualPages, residentPages;
    if (statm >> virtualPages >> residentPages)
        stats.sampledRssKiB = std::max(stats.sampledRssKiB, residentPages * sysconf(_SC_PAGESIZE) / 1024);
    stats.rows += rows;
    stats.raw += batch.size();
    stats.compressed += size;
    ++stats.batches;
    std::cout << "partition=" << id << " batch=" << stats.batches << " rows=" << rows
              << " raw_bytes=" << batch.size() << " zstd_bytes=" << size << '\n';
}

Stats mergePartition(std::vector<Worker> &workers, size_t id) {
    Stats stats;
    size_t totalBytes = 0;
    for (auto &worker : workers) totalBytes += worker.local[id].bytes.size();
    if (!totalBytes) return stats;
    std::string batch;
    size_t batchRows = 0;
    for (auto &worker : workers) {
        auto &part = worker.local[id];
        if (part.ends.empty()) continue;
        if (batch.empty() && part.bytes.size() <= BatchBytes) {
            batch = std::move(part.bytes);
            batchRows = part.ends.size();
        } else {
            // Reserve once and copy whole contiguous spans of complete events.
            batch.reserve(std::min(totalBytes, BatchBytes));
            size_t offset = 0;
            auto first = part.ends.begin();
            while (first != part.ends.end()) {
                size_t limit = offset + (BatchBytes - batch.size());
                auto last = std::upper_bound(first, part.ends.end(), limit);
                if (last == first) {
                    compressBatch(batch, batchRows, id, stats);
                    batch.clear();
                    batchRows = 0;
                    continue;
                }
                size_t end = *(last - 1);
                batch.append(part.bytes.data() + offset, end - offset);
                stats.copied += end - offset;
                batchRows += last - first;
                first = last;
                offset = end;
            }
        }
        part = {}; // Release this worker's memory before merging the next one.
    }
    if (!batch.empty()) compressBatch(batch, batchRows, id, stats);
    return stats;
}
} // namespace

void reportMemory(const char *stage) {
    std::cout << "memory=" << stage;
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        for (auto key : {"VmRSS:", "VmHWM:", "RssAnon:", "RssFile:"}) {
            if (line.starts_with(key))
                std::cout << ' ' << std::string_view(key).substr(0, strlen(key)-1)
                          << "_kib=" << std::stoull(line.substr(strlen(key)));
        }
    }
    std::cout << '\n';
}

void processJsonl(const std::filesystem::path &path, int account, unsigned workers) {
    auto start = Clock::now();
    auto results = readWorkers(path, account, workers);
    auto conversion = elapsed(start);
    reportMemory("before_merge");
    size_t rows = 0, failed = 0, missing = 0;
    for (const auto &worker : results) {
        rows += worker.rows;
        failed += worker.failed;
        missing += worker.missingId;
    }
    auto mergeStart = Clock::now();
    Stats total;
    for (size_t id = 0; id < PartitionCount; ++id) {
        auto stats = mergePartition(results, id);
        total.rows += stats.rows;
        total.raw += stats.raw;
        total.compressed += stats.compressed;
        total.copied += stats.copied;
        total.batches += stats.batches;
        total.sampledRssKiB = std::max(total.sampledRssKiB, stats.sampledRssKiB);
        total.compressionSeconds += stats.compressionSeconds;
    }
    double mergeSeconds = elapsed(mergeStart) - total.compressionSeconds;
    if (rows != total.rows + failed) throw std::logic_error("Partition row count mismatch");
    reportMemory("after_merge");
    std::cout << "read_convert_partition_s=" << conversion << " merge_s=" << mergeSeconds
              << " zstd_s=" << total.compressionSeconds << " merge_append_bytes=" << total.copied
              << " merge_sampled_rss_kib=" << total.sampledRssKiB
              << " rows=" << rows << " converted=" << total.rows << " failed=" << failed
              << " empty_or_missing_id=" << missing << " raw_bytes=" << total.raw
              << " zstd_bytes=" << total.compressed << " batches=" << total.batches << '\n';
}
