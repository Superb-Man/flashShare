#include "transfer/relay_buffer.h"

#include <cerrno>
#include <cstdlib>
#include <system_error>
#include <unistd.h>
#include <utility>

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

RelayBuffer::~RelayBuffer() {
    abort();
    if (writer_.joinable()) writer_.join();
}

bool RelayBuffer::start_writer(int file_fd, WrittenCallback on_written) {
    if (file_fd < 0 || writer_.joinable()) return false;
    file_fd_ = file_fd;
    on_written_ = std::move(on_written);
    try {
        writer_ = std::thread(&RelayBuffer::write_file, this);
    } catch (const std::system_error&) {
        file_fd_ = -1;
        on_written_ = {};
        return false;
    }
    return true;
}

bool RelayBuffer::finish_writer() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
    }
    changed_.notify_all();
    if (writer_.joinable()) writer_.join();

    std::lock_guard<std::mutex> lock(mutex_);
    if (writer_error_ || aborted_ || !write_queue_.empty()) {
        errno = writer_error_ ? writer_error_ : EIO;
        return false;
    }
    return true;
}

bool RelayBuffer::push(Chunk chunk) {
    if (!chunk || chunk->empty() || chunk->size() > max_queued_) return false;
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] {
        return aborted_ || closed_ || queued_bytes_ + chunk->size() <= max_queued_;
    });
    if (aborted_ || closed_) return false;
    auto ticket = std::make_shared<Item>();
    ticket->chunk = std::move(chunk);
    send_queue_.push_back(ticket);
    write_queue_.push_back(ticket);
    queued_bytes_ += ticket->chunk->size();
    lock.unlock();
    changed_.notify_all();
    return true;
}

bool RelayBuffer::pop_for_send(Chunk& chunk, Ticket& ticket) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return aborted_ || closed_ || !send_queue_.empty(); });
    if (aborted_ || send_queue_.empty()) return false;
    ticket = std::move(send_queue_.front());
    send_queue_.pop_front();
    chunk = ticket->chunk;
    return true;
}

bool RelayBuffer::pop_for_write(Chunk& chunk, Ticket& ticket) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return aborted_ || closed_ || !write_queue_.empty(); });
    if (aborted_ || write_queue_.empty()) return false;
    ticket = std::move(write_queue_.front());
    write_queue_.pop_front();
    chunk = ticket->chunk;
    return true;
}

void RelayBuffer::complete(const Ticket& ticket, bool sent) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (sent) ticket->sent = true;
        else ticket->written = true;
        if (ticket->sent && ticket->written) queued_bytes_ -= ticket->chunk->size();
    }
    changed_.notify_all();
}

void RelayBuffer::sent(const Ticket& ticket) {
    complete(ticket, true);
}

void RelayBuffer::writer_failed(int error) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        writer_error_ = error;
        aborted_ = true;
    }
    changed_.notify_all();
}

void RelayBuffer::write_file() {
    for (;;) {
        Chunk chunk;
        Ticket ticket;
        if (!pop_for_write(chunk, ticket)) return;

        size_t written = 0;
        while (written < chunk->size()) {
            test_write_throttle_.before_write();
            const ssize_t n = ::write(file_fd_, chunk->data() + written,
                                      chunk->size() - written);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) {
                writer_failed(n == 0 ? EIO : errno);
                return;
            }
            test_write_throttle_.wrote(static_cast<size_t>(n));
            written += static_cast<size_t>(n);
        }

        written_bytes_ += written;
        if (on_written_ && !on_written_(written_bytes_)) {
            writer_failed(EIO);
            return;
        }
        complete(ticket, false);
    }
}

void RelayBuffer::abort() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        aborted_ = true;
    }
    changed_.notify_all();
}

} // namespace flashshare
