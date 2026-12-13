#include "pipeline.h"
#include "FirebaseReformat.h"
#include <zstd.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <experimental/simd>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <thread>
#include <syncstream>
#include <utility>
#include <stdexcept>
#include <system_error>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

namespace {
constexpr size_t PartitionCount = 50;
constexpr size_t BlockBytes = 1024 * 1024;
constexpr size_t DiscardInputBytes = 4 * BlockBytes;
constexpr size_t LocalMergeInputBytes = 16 * BlockBytes;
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

struct Batch {
    std::string bytes;
    size_t rows = 0;
};
struct Worker {
    std::array<Batch, PartitionCount> local;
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
    const size_t rangeStart = start;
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
        result.missingId += id.empty();
        formatted.emplace_back(partitionId(id), std::move(row));
    };

    const long osPage = sysconf(_SC_PAGESIZE);
    if (osPage <= 0) throw std::runtime_error("Cannot determine mmap page size");
    // Only advise on whole OS pages inside this worker's byte range.
    size_t discardFrom = start + (osPage - start % osPage) % osPage;
    while (start < end) {
        size_t blockEnd = start + std::min(end - start, BlockBytes);
        const bool atEnd = blockEnd == end;
        const size_t scannedBytes = blockEnd - rangeStart;
        if (!atEnd) {
            size_t aligned = blockEnd - blockEnd % osPage;
            size_t nextEnd = blockEnd + std::min(end - blockEnd, BlockBytes);
            // Advisory read-ahead. mmap on demand also works if the kernel declines the hint.
            madvise(const_cast<char *>(data + aligned), nextEnd - aligned, MADV_WILLNEED);
        }
        scanNewlines(data, start, blockEnd, convertRow);
        if (atEnd && rowStart < end) convertRow(end);
        for (const auto &[partition, row] : formatted) {
            auto &local = result.local[partition];
            local.bytes.append(row);
            ++local.rows;
        }
        formatted.clear();
        if (atEnd || scannedBytes % DiscardInputBytes == 0) {
            // Keep the current block and the start of any unfinished row until they are safe to discard.
            size_t consumed = atEnd ? end : std::min(start, rowStart);
            size_t discardEnd = consumed - consumed % osPage;
            if (discardEnd > discardFrom) {
                if (madvise(const_cast<char *>(data + discardFrom), discardEnd - discardFrom,
                            MADV_DONTNEED) != 0)
                    throw std::system_error(errno, std::generic_category(), "madvise(MADV_DONTNEED)");
                discardFrom = discardEnd;
            }
        }
        if (atEnd || scannedBytes % LocalMergeInputBytes == 0) {
            merge(result.local);
        }
        start = blockEnd;
    }
    return result;
}

struct GlobalPartition {
    std::mutex mutex;
    Batch open;
    size_t batches = 0;
};

struct BatchJob {
    size_t partition, sequence, rows;
    std::string bytes;
};

// The compression queue is unbounded. The threads are destroyed first, while the
// queue, condition variable and callback are still alive (also on unwind).
class BatchPool {
    std::mutex mutex;
    std::condition_variable_any ready;
    std::deque<BatchJob> pending;
    size_t queuedBytes = 0, peakBytes = 0;
    bool closed = false;
    std::exception_ptr error;
    std::function<void(BatchJob)> handle;
    std::vector<std::jthread> threads;

    void run(std::stop_token stop) {
        try {
            for (;;) {
                BatchJob job;
                {
                    std::unique_lock lock(mutex);
                    ready.wait(lock, stop, [&] { return closed || error || !pending.empty(); });
                    if (stop.stop_requested() || error || pending.empty()) return;
                    queuedBytes -= pending.front().bytes.size();
                    job = std::move(pending.front());
                    pending.pop_front();
                }
                handle(std::move(job));
            }
        } catch (...) {
            {
                std::lock_guard lock(mutex);
                if (!error) error = std::current_exception();
            }
            ready.notify_all();
        }
    }

public:
    BatchPool(size_t count, std::function<void(BatchJob)> callback) : handle(std::move(callback)) {
        for (size_t i = 0; i < count; ++i)
            threads.emplace_back([this](std::stop_token stop) { run(stop); });
    }

    void submit(BatchJob job) {
        {
            std::lock_guard lock(mutex);
            if (error) std::rethrow_exception(error);
            pending.push_back(std::move(job));
            queuedBytes += pending.back().bytes.size();
            peakBytes = std::max(peakBytes, queuedBytes);
        }
        ready.notify_one();
    }

    // Called after every producer of this queue has finished.
    size_t finish() {
        {
            std::lock_guard lock(mutex);
            closed = true;
        }
        ready.notify_all();
        for (auto &thread : threads) thread.join();
        if (error) std::rethrow_exception(error);
        return peakBytes;
    }
};

struct CompressionStats {
    Clock::time_point start;
    std::mutex mutex;
    size_t rows = 0, raw = 0, compressed = 0, batches = 0;
    Clock::time_point lastBatch{};

    void record(const BatchJob &job, size_t rawBytes, size_t compressedBytes) {
        std::lock_guard lock(mutex);
        lastBatch = Clock::now();
        rows += job.rows;
        raw += rawBytes;
        compressed += compressedBytes;
        ++batches;
        std::osyncstream(std::cout) << "partition=" << job.partition << " batch=" << job.sequence
            << " rows=" << job.rows << " raw_bytes=" << rawBytes << " zstd_bytes=" << compressedBytes
            << " compressed_offset_s=" << std::chrono::duration<double>(lastBatch - start).count() << '\n';
    }
};

void compressBatch(BatchJob job, CompressionStats &stats) {
    const size_t rawBytes = job.bytes.size();
    const size_t bound = ZSTD_compressBound(rawBytes);
    auto dest = std::make_unique_for_overwrite<char[]>(bound);
    const size_t size = ZSTD_compress(dest.get(), bound, job.bytes.data(), rawBytes, 9);
    if (ZSTD_isError(size)) throw std::runtime_error(ZSTD_getErrorName(size));
    std::string{}.swap(job.bytes);
    dest.reset();
    stats.record(job, rawBytes, size);
}

void mergeLocal(Batch &local, GlobalPartition &global, size_t id, BatchPool &compression) {
    if (local.rows == 0) return;
    Batch sealed;
    size_t sequence;
    {
        auto incoming = std::exchange(local, Batch{});
        std::lock_guard lock(global.mutex);
        auto &open = global.open;
        if (open.rows == 0) {
            open = std::move(incoming);
        } else {
            open.bytes.append(incoming.bytes);
            open.rows += incoming.rows;
        }
        if (open.bytes.size() < BatchBytes) return;
        sealed = std::exchange(open, Batch{});
        sequence = ++global.batches;
    }
    compression.submit({id, sequence, sealed.rows, std::move(sealed.bytes)});
}

struct MergedLog {
    char path[24] = "merged-XXXXXX.txt";
    std::unique_ptr<FILE, int (*)(FILE *)> file{nullptr, fclose};
    std::mutex mutex;

    Clock::time_point lastMerge{};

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
        lastMerge = Clock::now();
    }
};

struct Counts {
    size_t rows = 0, failed = 0, missingId = 0;
    double convertSeconds = 0, mergeSeconds = 0;
    Counts &operator+=(const Counts &other) {
        rows += other.rows;
        failed += other.failed;
        missingId += other.missingId;
        convertSeconds += other.convertSeconds;
        mergeSeconds += other.mergeSeconds;
        return *this;
    }
};

using GlobalPartitions = std::array<GlobalPartition, PartitionCount>;

Counts processFile(const Shard &shard, int account, unsigned workers, GlobalPartitions &globals,
                   BatchPool &compression, MergedLog &log,
                   Clock::time_point runStart, Clock::time_point convertStart) {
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
    std::vector<std::future<Counts>> jobs;
    for (auto [first, last] : ranges) {
        jobs.push_back(std::async(std::launch::async, [&, first, last] {
            const auto workerStart = Clock::now();
            double mergeSeconds = 0;
            auto worker = convert(input.data, first, last, account, [&](auto &local) {
                const auto mergeStart = Clock::now();
                for (size_t id = 0; id < PartitionCount; ++id)
                    mergeLocal(local[id], globals[id], id, compression);
                mergeSeconds += elapsed(mergeStart);
            });
            const double conversion = elapsed(workerStart) - mergeSeconds;
            return Counts{worker.rows, worker.failed, worker.missingId, conversion, mergeSeconds};
        }));
    }
    Counts total;
    for (auto &job : jobs) total += job.get();
    const auto merged = Clock::now();
    log.record(shard.source);
    std::osyncstream(std::cout) << "merged_source=" << shard.source << " rows=" << total.rows
        << " converted=" << total.rows - total.failed << " failed=" << total.failed
        << " worker_convert_s=" << total.convertSeconds << " worker_merge_s=" << total.mergeSeconds
        << " read_convert_merge_s=" << std::chrono::duration<double>(merged - convertStart).count()
        << std::fixed << std::setprecision(6)
        << " convert_start_offset_s=" << std::chrono::duration<double>(convertStart - runStart).count()
        << " merge_done_offset_s=" << std::chrono::duration<double>(merged - runStart).count() << '\n';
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

void processShards(const std::vector<Shard> &shards, int account, unsigned workers, Clock::time_point start,
                   const std::function<void(const Shard &)> &prepare) {
    GlobalPartitions globals;
    CompressionStats stats{start};
    BatchPool compression(16, [&](BatchJob job) { compressBatch(std::move(job), stats); });
    MergedLog log;
    constexpr size_t prepareThreads = 4;
    constexpr size_t convertThreads = 4;
    constexpr size_t maxPrefetched = 8;
    std::mutex stateMutex;
    std::condition_variable_any stateChanged;
    std::deque<size_t> ready;
    size_t nextIndex = 0;
    // A shard counts from reservation for download until a converter takes it.
    size_t prefetched = 0;
    Counts total;
    std::exception_ptr processingError;

    auto prepareFiles = [&](std::stop_token stop) {
        for (;;) {
            size_t index;
            {
                std::unique_lock lock(stateMutex);
                stateChanged.wait(lock, stop, [&] {
                    return processingError || nextIndex == shards.size() || prefetched < maxPrefetched;
                });
                if (stop.stop_requested() || processingError || nextIndex == shards.size()) return;
                index = nextIndex++;
                ++prefetched;
            }
            prepare(shards[index]);
            {
                std::lock_guard lock(stateMutex);
                ready.push_back(index);
            }
            stateChanged.notify_all();
        }
    };

    auto convertFiles = [&](std::stop_token stop) {
        for (;;) {
            size_t index;
            Clock::time_point convertStart;
            {
                std::unique_lock lock(stateMutex);
                stateChanged.wait(lock, stop, [&] {
                    return processingError || !ready.empty() || (nextIndex == shards.size() && prefetched == 0);
                });
                if (stop.stop_requested() || processingError || ready.empty()) return;
                index = ready.front();
                ready.pop_front();
                --prefetched;
                convertStart = Clock::now();
            }
            stateChanged.notify_all();
            const auto &shard = shards[index];
            const auto counts = processFile(shard, account, workers, globals, compression, log, start, convertStart);
            std::filesystem::remove(shard.jsonl);
            {
                std::lock_guard lock(stateMutex);
                total += counts;
            }
        }
    };

    auto recordError = [&] {
        {
            std::lock_guard lock(stateMutex);
            if (!processingError) processingError = std::current_exception();
        }
        stateChanged.notify_all();
    };
    auto runStage = [&](auto stage) {
        return [&, stage](std::stop_token stop) {
            try {
                stage(stop);
            } catch (...) {
                recordError();
            }
        };
    };

    std::vector<std::jthread> threads;
    threads.reserve(prepareThreads + convertThreads);
    try {
        for (size_t i = 0; i < convertThreads; ++i)
            threads.emplace_back(runStage(convertFiles));
        for (size_t i = 0; i < prepareThreads; ++i)
            threads.emplace_back(runStage(prepareFiles));
    } catch (...) {
        recordError();
    }
    for (auto &thread : threads) thread.join();
    if (processingError) std::rethrow_exception(processingError);
    // All producers have joined. Flush the shared tails once for the entire run.
    auto flushing = Clock::now();
    size_t fullBatches = 0;
    for (size_t id = 0; id < globals.size(); ++id) {
        auto &global = globals[id];
        fullBatches += global.batches;
        if (global.open.rows)
            compression.submit({id, ++global.batches, global.open.rows, std::move(global.open.bytes)});
    }
    const size_t rawQueuePeak = compression.finish();
    const double compressionTail = std::chrono::duration<double>(stats.lastBatch - log.lastMerge).count();
    std::cout << "raw_queue_peak_bytes=" << rawQueuePeak
        << " last_merge_to_last_compress_s=" << std::max(0.0, compressionTail) << '\n';
    if (total.rows != stats.rows + total.failed) throw std::logic_error("Partition row count mismatch");
    std::cout << "final_flush_s=" << elapsed(flushing) << " rows=" << total.rows
        << " converted=" << stats.rows << " failed=" << total.failed
        << " empty_or_missing_id=" << total.missingId << " raw_bytes=" << stats.raw
        << " zstd_bytes=" << stats.compressed << " batches=" << stats.batches
        << " batches_before_final_flush=" << fullBatches << '\n';
}
