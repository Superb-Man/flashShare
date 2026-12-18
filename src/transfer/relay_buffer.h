#pragma once

#include "transfer/part_write_throttle.h"

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

// Shares each received chunk with the downstream sender and a separate .part
// writer. The queue stays bounded until both workers finish a chunk.
namespace flashshare {

class RelayBuffer {
public:
    using Chunk = std::shared_ptr<std::vector<uint8_t>>;
    using WrittenCallback = std::function<bool(uint64_t)>;

    struct Item {
        Chunk chunk;
        bool sent = false;
        bool written = false;
    };
    using Ticket = std::shared_ptr<Item>;

    RelayBuffer();
    ~RelayBuffer();

    bool start_writer(int file_fd, WrittenCallback on_written);
    bool finish_writer();
    bool push(Chunk chunk);
    bool pop_for_send(Chunk& chunk, Ticket& ticket);
    void sent(const Ticket& ticket);
    void abort();

private:
    bool pop_for_write(Chunk& chunk, Ticket& ticket);
    void complete(const Ticket& ticket, bool sent);
    void write_file();
    void writer_failed(int error);

    size_t max_queued_ = 4 * 1024 * 1024;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<Ticket> send_queue_;
    std::deque<Ticket> write_queue_;
    size_t queued_bytes_ = 0;
    bool closed_ = false;
    bool aborted_ = false;
    int writer_error_ = 0;
    int file_fd_ = -1; // Owned by CheckpointWorker.
    WrittenCallback on_written_;
    PartWriteThrottle test_write_throttle_;
    std::thread writer_;
    uint64_t written_bytes_ = 0;
};

} // namespace flashshare
