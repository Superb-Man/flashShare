#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <vector>

// Bounded queue for the experimental buffered relay path. The receive thread
// writes each chunk to .part, then hands the same memory to the send worker.
namespace flashshare {

class RelayBuffer {
public:
    using Chunk = std::shared_ptr<std::vector<uint8_t>>;

    RelayBuffer();
    bool push(Chunk chunk);
    bool pop(Chunk& chunk);
    void abort();

private:
    size_t max_queued_ = 4 * 1024 * 1024;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<Chunk> chunks_;
    size_t queued_bytes_ = 0;
    bool aborted_ = false;
};

} // namespace flashshare
