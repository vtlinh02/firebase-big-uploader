#include "pipeline.h"
#include "FirebaseReformat.h"
#include <zstd.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <deque>
#include <experimental/simd>
#include <fcntl.h>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <syncstream>
#include <utility>
#include <stdexcept>
#include <system_error>
#include <unistd.h>

namespace {
constexpr size_t PartitionCount = 50;
constexpr size_t BlockBytes = 1024 * 1024;
constexpr size_t LocalMergeInputBytes = 16 * BlockBytes;
constexpr size_t BatchBytes = 210 * 1024 * 1024;

constexpr size_t CompressionQueueBytes = 1024 * BlockBytes;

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

struct GlobalPartition {
    std::mutex mutex;
    Batch open;
    size_t batches = 0;
};

struct BatchJob {
    size_t partition, sequence, rows;
    std::string bytes;
};

template<class Job>
class ThreadPool {
    struct PendingJob {
        Job job;
        size_t bytes;
    };
    std::mutex mutex;
    std::condition_variable_any ready;
    std::condition_variable space;
    const size_t queueLimit;
    std::deque<PendingJob> pending;
    size_t queuedBytes = 0, peakBytes = 0;
    bool closed = false;
    std::exception_ptr error;
    std::function<void(Job)> handle;
    // Join threads before their shared state is destroyed, including on unwind.
    std::vector<std::jthread> threads;

    void run(std::stop_token stop) {
        try {
            for (;;) {
                Job job;
                {
                    std::unique_lock lock(mutex);
                    ready.wait(lock, stop, [&] { return closed || error || !pending.empty(); });
                    if (stop.stop_requested() || error || pending.empty()) return;
                    queuedBytes -= pending.front().bytes;
                    job = std::move(pending.front().job);
                    pending.pop_front();
                }
                space.notify_all();
                handle(std::move(job));
            }
        } catch (...) {
            {
                std::lock_guard lock(mutex);
                if (!error) error = std::current_exception();
                pending.clear();
                queuedBytes = 0;
            }
            ready.notify_all();
            space.notify_all();
        }
    }

public:
    ThreadPool(size_t count, std::function<void(Job)> callback,
               size_t maxQueuedBytes = std::numeric_limits<size_t>::max())
        : queueLimit(maxQueuedBytes), handle(std::move(callback)) {
        threads.reserve(count);
        for (size_t i = 0; i < count; ++i)
            threads.emplace_back([this](std::stop_token stop) { run(stop); });
    }

    void submit(Job job, size_t bytes = 0) {
        {
            const size_t maxBefore = queueLimit - std::min(bytes, queueLimit);
            std::unique_lock lock(mutex);
            space.wait(lock, [&] { return closed || error || queuedBytes <= maxBefore; });
            if (error) std::rethrow_exception(error);
            if (closed) throw std::logic_error("Submit to a closed pool");
            pending.push_back({std::move(job), bytes});
            queuedBytes += bytes;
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
        space.notify_all();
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

void mergeLocal(Batch &local, GlobalPartition &global, size_t id, ThreadPool<BatchJob> &compression) {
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
    const size_t bytes = sealed.bytes.size();
    compression.submit({id, sequence, sealed.rows, std::move(sealed.bytes)}, bytes);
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
    Counts &operator+=(const Counts &other) {
        rows += other.rows;
        failed += other.failed;
        missingId += other.missingId;
        return *this;
    }
};

using GlobalPartitions = std::array<GlobalPartition, PartitionCount>;

Counts processStream(const std::string &source, int account, GlobalPartitions &globals,
                     ThreadPool<BatchJob> &compression, MergedLog &log, Clock::time_point runStart,
                     const std::function<void(const std::string &, const StreamReader &)> &stream) {
    const auto started = Clock::now();
    Clock::time_point firstRow{}, eof;
    Counts total;
    std::array<Batch, PartitionCount> local;
    eventcore::FirebaseReformat formatter;
    simdjson::ondemand::parser parser;
    std::vector<int8_t> scratch;
    std::stringstream formatted;
    std::string id, partial;
    auto input = std::make_unique_for_overwrite<char[]>(BlockBytes);
    size_t scanned = 0, inputBytes = 0;
    double readSeconds = 0, mergeSeconds = 0, convertSeconds = 0;

    auto convertRow = [&](std::string_view line) {
        if (total.rows == 0) firstRow = Clock::now();
        ++total.rows;
        formatted.unsetf(std::ios_base::floatfield);
        formatted.precision(6);
        auto [row, ok] = formatter.reformatRow(account, line, scratch, parser, formatted, id);
        if (!ok) { ++total.failed; return; }
        total.missingId += id.empty();
        auto &batch = local[partitionId(id)];
        batch.bytes.append(row);
        ++batch.rows;
    };
    auto merge = [&] {
        const auto mergeStart = Clock::now();
        for (size_t partition = 0; partition < PartitionCount; ++partition)
            mergeLocal(local[partition], globals[partition], partition, compression);
        mergeSeconds += elapsed(mergeStart);
    };

    stream(source, [&](int fd) {
        for (;;) {
            const auto readStart = Clock::now();
            ssize_t size;
            do {
                size = read(fd, input.get(), std::min(BlockBytes, LocalMergeInputBytes - scanned));
            } while (size < 0 && errno == EINTR);
            const int readError = errno;
            readSeconds += elapsed(readStart);
            if (size < 0) throw std::system_error(readError, std::generic_category(), "read JSONL");
            if (size == 0) break;

            const auto converting = Clock::now();
            size_t rowStart = 0;
            const size_t bytes = static_cast<size_t>(size);
            scanNewlines(input.get(), 0, bytes, [&](size_t rowEnd) {
                std::string_view line(input.get() + rowStart, rowEnd - rowStart);
                if (partial.empty()) {
                    convertRow(line);
                } else {
                    partial.append(line);
                    convertRow(partial);
                    partial.clear();
                }
                rowStart = rowEnd + 1;
            });
            if (rowStart < bytes) partial.append(input.get() + rowStart, bytes - rowStart);
            convertSeconds += elapsed(converting);
            inputBytes += bytes;
            scanned += bytes;
            if (scanned == LocalMergeInputBytes) {
                merge();
                scanned = 0;
            }
        }
        eof = Clock::now();
    });
    // The downloader and gzip both succeeded. Handle an unterminated final line.
    if (!partial.empty()) {
        const auto converting = Clock::now();
        convertRow(partial);
        convertSeconds += elapsed(converting);
    }
    merge();
    const auto merged = Clock::now();
    log.record(source);
    std::osyncstream(std::cout) << std::fixed << std::setprecision(6)
        << "merged_source=" << source << " rows=" << total.rows
        << " converted=" << total.rows - total.failed << " failed=" << total.failed
        << " input_bytes=" << inputBytes << " workers=1"
        << " worker_convert_s=" << convertSeconds << " worker_merge_s=" << mergeSeconds
        << " stream_read_s=" << readSeconds
        << " stream_start_offset_s=" << std::chrono::duration<double>(started - runStart).count()
        << " first_row_offset_s=" << (total.rows ? std::chrono::duration<double>(firstRow - runStart).count() : -1.0)
        << " stream_eof_offset_s=" << std::chrono::duration<double>(eof - runStart).count()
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

void processShards(const std::vector<std::string> &shards, int account, Clock::time_point start,
                   const std::function<void(const std::string &, const StreamReader &)> &stream) {
    GlobalPartitions globals;
    CompressionStats stats{start};
    ThreadPool<BatchJob> compression(16, [&](BatchJob job) { compressBatch(std::move(job), stats); },
                                     CompressionQueueBytes);
    MergedLog log;
    Counts total;
    std::mutex totalMutex;

    constexpr size_t streamThreads = 16;
    ThreadPool<const std::string *> workers(std::min(streamThreads, shards.size()), [&](const std::string *source) {
        const auto counts = processStream(*source, account, globals, compression, log, start, stream);
        std::lock_guard lock(totalMutex);
        total += counts;
    });
    for (const auto &source : shards) workers.submit(&source);
    workers.finish();
    // All producers have joined. Flush the shared tails once for the entire run.
    auto flushing = Clock::now();
    size_t fullBatches = 0;
    for (size_t id = 0; id < globals.size(); ++id) {
        auto &global = globals[id];
        fullBatches += global.batches;
        if (global.open.rows) {
            const size_t bytes = global.open.bytes.size();
            compression.submit({id, ++global.batches, global.open.rows, std::move(global.open.bytes)}, bytes);
        }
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
