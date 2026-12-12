#include "pipeline.h"
#include "FirebaseReformat.h"
#include <zstd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <experimental/simd>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <span>
#include <syncstream>
#include <utility>
#include <stdexcept>
#include <system_error>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

namespace {
constexpr size_t PartitionCount = 40;
constexpr size_t BlockBytes = 1024 * 1024;
constexpr size_t LocalMergeBytes = 10 * 1024 * 1024;
constexpr size_t BatchBytes = 100 * 1024 * 1024;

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

template<class Merge>
Worker convert(const char *data, size_t start, size_t end, int account, Merge merge) {
    Worker result;
    size_t pendingBytes = 0;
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
        if (row.size() > BatchBytes) throw std::runtime_error("Formatted event exceeds batch size limit");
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
        for (const auto &[partition, row] : formatted) {
            result.local[partition].append(row);
            pendingBytes += row.size();
        }
        formatted.clear();
        if (pendingBytes >= LocalMergeBytes || blockEnd == end) {
            merge(result.local);
            pendingBytes = 0;
        }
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

struct Batch {
    std::string bytes;
    size_t rows = 0;
};

struct GlobalPartition {
    std::mutex mutex;
    Batch open;
    size_t batches = 0;
};

struct UploadSink {
    std::mutex mutex;
    size_t rows = 0, raw = 0, compressed = 0, batches = 0;

    void uploadToS3(size_t id, size_t sequence, size_t count, size_t rawBytes,
                    std::span<const char> payload) {
        // Simulated upload. The caller owns the payload until this call returns.
        std::lock_guard lock(mutex);
        rows += count;
        raw += rawBytes;
        compressed += payload.size();
        ++batches;
        std::osyncstream(std::cout) << "partition=" << id << " batch=" << sequence
            << " rows=" << count << " raw_bytes=" << rawBytes << " zstd_bytes=" << payload.size() << '\n';
    }
};

void compressAndUpload(Batch batch, size_t id, size_t sequence, UploadSink &sink) {
    size_t bound = ZSTD_compressBound(batch.bytes.size());
    auto dest = std::make_unique_for_overwrite<char[]>(bound);
    size_t size = ZSTD_compress(dest.get(), bound, batch.bytes.data(), batch.bytes.size(), 9);
    if (ZSTD_isError(size)) throw std::runtime_error(ZSTD_getErrorName(size));
    sink.uploadToS3(id, sequence, batch.rows, batch.bytes.size(), {dest.get(), size});
}

double mergeLocal(Partition &local, GlobalPartition &global, size_t id, UploadSink &sink) {
    double compressionSeconds = 0;
    size_t first = 0, offset = 0;
    while (first < local.ends.size()) {
        Batch sealed;
        size_t sequence;
        {
            std::lock_guard lock(global.mutex);
            auto &open = global.open;
            if (first == 0 && open.rows == 0 && local.bytes.size() <= BatchBytes) {
                open.bytes.swap(local.bytes);
                open.rows = local.ends.size();
                first = local.ends.size();
            } else {
                // Copy one contiguous span ending at the last whole event that fits.
                size_t limit = offset + (BatchBytes - open.bytes.size());
                auto last = std::upper_bound(local.ends.begin() + first, local.ends.end(), limit);
                size_t next = static_cast<size_t>(last - local.ends.begin());
                if (first < next) {
                    size_t end = local.ends[next - 1];
                    open.bytes.append(local.bytes.data() + offset, end - offset);
                    open.rows += next - first;
                    offset = end;
                    first = next;
                }
            }
            if (first == local.ends.size() && open.bytes.size() < BatchBytes) break;
            sealed = std::exchange(open, Batch{});
            sequence = ++global.batches;
        }
        auto compressStart = Clock::now();
        compressAndUpload(std::move(sealed), id, sequence, sink);
        compressionSeconds += elapsed(compressStart);
    }
    local = {};
    return compressionSeconds;
}

struct MergedLog {
    char path[24] = "merged-XXXXXX.txt";
    std::unique_ptr<FILE, int (*)(FILE *)> file{nullptr, fclose};
    std::mutex mutex;

    MergedLog() {
        int fd = mkostemps(path, 4, O_CLOEXEC);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "create merge log");
        file.reset(fdopen(fd, "w"));
        if (!file) {
            int error = errno;
            close(fd);
            throw std::system_error(error, std::generic_category(), "open merge log");
        }
        std::cout << "merged_log=" << path << '\n';
    }
    void record(const std::string &source) {
        std::lock_guard lock(mutex);
        if (fprintf(file.get(), "merged\t%s\n", source.c_str()) < 0 || fflush(file.get()) != 0)
            throw std::system_error(errno, std::generic_category(), "write merge log");
    }
};

struct Counts {
    size_t rows = 0, failed = 0, missingId = 0;
    double convertSeconds = 0, mergeSeconds = 0, compressionSeconds = 0;
    Counts &operator+=(const Counts &other) {
        rows += other.rows;
        failed += other.failed;
        missingId += other.missingId;
        convertSeconds += other.convertSeconds;
        mergeSeconds += other.mergeSeconds;
        compressionSeconds += other.compressionSeconds;
        return *this;
    }
};

using GlobalPartitions = std::array<GlobalPartition, PartitionCount>;

Counts processFile(const Shard &shard, int account, unsigned workers, GlobalPartitions &globals,
                   UploadSink &sink, MergedLog &log) {
    auto start = Clock::now();
    Mapping input(shard.jsonl);
    std::vector<std::pair<size_t, size_t>> ranges;
    size_t begin = 0;
    workers = static_cast<unsigned>(std::min<size_t>(workers, input.size));
    for (size_t i = 1; i <= workers && begin < input.size; ++i) {
        size_t cut = (input.size / workers) * i + ((input.size % workers) * i) / workers;
        if (cut <= begin) continue;
        if (cut < input.size && input.data[cut - 1] != '\n') {
            auto lf = static_cast<const char *>(memchr(input.data + cut, '\n', input.size - cut));
            cut = lf ? size_t(lf - input.data) + 1 : input.size;
        }
        ranges.emplace_back(begin, cut);
        begin = cut;
    }
    std::atomic<size_t> remaining(ranges.size());
    std::vector<std::future<Counts>> jobs;
    for (auto [first, last] : ranges) {
        jobs.push_back(std::async(std::launch::async, [&, first, last] {
            const auto workerStart = Clock::now();
            double mergeAndCompress = 0, compression = 0;
            auto worker = convert(input.data, first, last, account, [&](auto &local) {
                const auto mergeStart = Clock::now();
                for (size_t id = 0; id < PartitionCount; ++id)
                    compression += mergeLocal(local[id], globals[id], id, sink);
                mergeAndCompress += elapsed(mergeStart);
            });
            const double conversion = elapsed(workerStart) - mergeAndCompress;
            if (remaining.fetch_sub(1) == 1) log.record(shard.source);
            return Counts{worker.rows, worker.failed, worker.missingId, conversion,
                          mergeAndCompress - compression, compression};
        }));
    }
    if (ranges.empty()) log.record(shard.source);
    Counts total;
    for (auto &job : jobs) total += job.get();
    std::osyncstream(std::cout) << "merged_source=" << shard.source << " rows=" << total.rows
        << " converted=" << total.rows - total.failed << " failed=" << total.failed
        << " worker_convert_s=" << total.convertSeconds << " worker_merge_s=" << total.mergeSeconds
        << " worker_compress_upload_s=" << total.compressionSeconds
        << " read_convert_merge_s=" << elapsed(start) << '\n';
    return total;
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

void processShards(const std::vector<Shard> &shards, int account, unsigned workers,
                   const std::function<void(const Shard &)> &download,
                   const std::function<void(const Shard &)> &decompress) {
    GlobalPartitions globals;
    UploadSink sink;
    MergedLog log;
    std::vector<std::future<Counts>> files;
    constexpr size_t groupSize = 4;
    std::vector<std::future<void>> groupReady;
    for (const auto &shard : shards) {
        std::promise<void> jsonlReady;
        groupReady.push_back(jsonlReady.get_future());
        files.push_back(std::async(std::launch::async, [&, jsonlReady = std::move(jsonlReady)]() mutable {
            try {
                download(shard);
                decompress(shard);
            } catch (...) {
                jsonlReady.set_exception(std::current_exception());
                throw;
            }
            jsonlReady.set_value();
            return processFile(shard, account, workers, globals, sink, log);
        }));
        if (groupReady.size() == groupSize) {
            for (auto &ready : groupReady) ready.get();
            groupReady.clear();
        }
    }
    Counts total;
    for (auto &file : files) total += file.get();
    // All producers have joined. Flush the shared tails once for the entire run.
    auto flushing = Clock::now();
    size_t fullBatches = sink.batches;
    for (size_t id = 0; id < globals.size(); ++id) {
        auto &global = globals[id];
        if (global.open.rows)
            compressAndUpload(std::move(global.open), id, ++global.batches, sink);
    }
    if (total.rows != sink.rows + total.failed) throw std::logic_error("Partition row count mismatch");
    std::cout << "final_flush_s=" << elapsed(flushing) << " rows=" << total.rows
        << " converted=" << sink.rows << " failed=" << total.failed
        << " empty_or_missing_id=" << total.missingId << " raw_bytes=" << sink.raw
        << " zstd_bytes=" << sink.compressed << " batches=" << sink.batches
        << " batches_before_final_flush=" << fullBatches << '\n';
}
