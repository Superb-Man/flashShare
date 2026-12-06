#include "transfer/relay_buffer.h"

#include <cerrno>
#include <cstdlib>

namespace flashshare {

RelayBuffer::RelayBuffer() {
    // Test-only queue size. Normal transfers keep the 4 MiB limit.
    const char* value = std::getenv("FLASHSHARE_TEST_RELAY_QUEUE_MB");
    if (!value) return;

    char* end = nullptr;
    errno = 0;
    const unsigned long megabytes = std::strtoul(value, &end, 10);
    if (end != value && *end == '\0' && errno == 0 &&
        megabytes >= 1 && megabytes <= 256) {
        max_queued_ = static_cast<size_t>(megabytes) * 1024 * 1024;
    }
}

bool RelayBuffer::push(Chunk chunk) {
    if (!chunk || chunk->empty() || chunk->size() > max_queued_) return false;
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] {
        return aborted_ || queued_bytes_ + chunk->size() <= max_queued_;
    });
    if (aborted_) return false;
    queued_bytes_ += chunk->size();
    chunks_.push_back(std::move(chunk));
    lock.unlock();
    changed_.notify_all();
    return true;
}

bool RelayBuffer::pop(Chunk& chunk) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return aborted_ || !chunks_.empty(); });
    if (aborted_) return false;
    chunk = std::move(chunks_.front());
    chunks_.pop_front();
    queued_bytes_ -= chunk->size();
    lock.unlock();
    changed_.notify_all();
    return true;
}

void RelayBuffer::abort() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        aborted_ = true;
    }
    changed_.notify_all();
}

} // namespace flashshare
