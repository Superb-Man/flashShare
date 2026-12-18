#include "transfer/receive_pipe.h"

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <thread>
#include <unistd.h>
#include <system_error>
#include <utility>

// Receives unencrypted bytes through kernel pipes. In relay mode tee() gives
// the forwarding worker one branch while a separate writer saves the other.

namespace flashshare {

ReceivePipe::ReceivePipe(bool relay) : pipe_count_(relay ? PIPE_COUNT : 1), relay_(relay) {
    // Allow the benchmark to match the shared design's total pipe capacity.
    if (relay_) {
        if (const char* value = std::getenv("FLASHSHARE_TEST_RELAY_PIPE_COUNT")) {
            char* end = nullptr;
            errno = 0;
            const unsigned long count = std::strtoul(value, &end, 10);
            if (errno == 0 && end != value && *end == '\0' && count > 0 && count <= PIPE_COUNT) {
                pipe_count_ = count;
            }
        }
    }

    if (::pipe(receive_pipes_[0].fds) != 0) return;

    // Size relay pipes for a whole writer batch. Keep roughly the shared
    // design's budget: 1 MiB of queued data plus the active receive pipe.
    // The pipe experiments set their own sizes to compare specific budgets.
    const bool size_for_batch = relay_ && !std::getenv("FLASHSHARE_TEST_KEEP_RX_PIPE_SIZE") &&
        ::fcntl(receive_pipes_[0].fds[1], F_SETPIPE_SZ, WRITE_CHUNK_SIZE) > 0;
    
    if (size_for_batch && pipe_count_ == PIPE_COUNT) {
        pipe_count_ = 1 + (1024 * 1024) / WRITE_CHUNK_SIZE;
    }

    for (size_t i = 1; i < pipe_count_; ++i) {
        if (::pipe(receive_pipes_[i].fds) != 0) return;

        if (size_for_batch) {
            ::fcntl(receive_pipes_[i].fds[1], F_SETPIPE_SZ, WRITE_CHUNK_SIZE);
        }
    }
    if (relay_) {
        if (::pipe(forward_fds_) != 0) return;
        // Best effort: keep the existing forwarding queue size.
        ::fcntl(forward_fds_[1], F_SETPIPE_SZ, 1024 * 1024);
    }
    valid_ = true;
}

ReceivePipe::~ReceivePipe() {
    finish_writer();
    close_receive_pipes();
    for (int fd : forward_fds_) if (fd >= 0) ::close(fd);
}

void ReceivePipe::close_receive_pipes() {
    for (auto& pipe : receive_pipes_) {
        for (int& fd : pipe.fds) {
            if (fd < 0) continue;
            ::close(fd);
            fd = -1;
        }
    }
}

/*
 * Start one writer for this file so receiving and saving can run separately.
 */
bool ReceivePipe::start_writer(int file_fd, WrittenCallback on_written) {
    if (!valid_ || !relay_ || file_fd < 0 || writer_.joinable()) return false;
    file_fd_ = file_fd;
    on_written_ = std::move(on_written);
    try {
        writer_ = std::thread(&ReceivePipe::write_file, this);
    } catch (const std::system_error&) {
        return false;
    }
    return true;
}

/*
 * Wait for all queued bytes to reach .part before finishing the file.
 * Report an error if the writer could not save everything.
 */
bool ReceivePipe::finish_writer() {
    if (!relay_) return true;
    if (writer_.joinable()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            writer_closed_ = true;
        }
        changed_.notify_all();
        writer_.join();
        // The downstream worker only needs the forwarding pipe from here.
        close_receive_pipes();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (writer_error_ || pending_pipes_ != 0) {
        errno = writer_error_ ? writer_error_ : EIO;
        return false;
    }
    return true;
}

/*
 * Write one receive pipe to .part. Publish only the bytes that reached the
 * file so a forwarder reading from .part cannot get ahead of the writer.
 */
bool ReceivePipe::write_part(int pipe_fd, int file_fd, size_t bytes, uint64_t& written) {
    while (bytes > 0) {
        test_write_throttle_.before_write();

        ssize_t n;
        do {
            n = ::splice(pipe_fd, nullptr, file_fd, nullptr,
                         std::min(bytes, WRITE_CHUNK_SIZE), 0);
        } while (n < 0 && errno == EINTR);
        if (n <= 0) {
            if (n == 0) errno = EIO;
            return false;
        }

        test_write_throttle_.wrote(static_cast<size_t>(n));
        bytes -= static_cast<size_t>(n);
        written += static_cast<uint64_t>(n);
        if (on_written_ && !on_written_(written)) {
            errno = EIO;
            return false;
        }
    }
    return true;
}

void ReceivePipe::write_file() {
    uint64_t written = 0;
    for (;;) {
        const Pipe* pipe;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            changed_.wait(lock, [&] {
                return pending_pipes_ != 0 || writer_closed_;
            });
            if (pending_pipes_ == 0) return;
            pipe = &receive_pipes_[first_pipe_];
        }

        // Keep the slot occupied while it is being drained. The receiver can
        // reuse it only after the last byte has reached .part.
        if (!write_part(pipe->fds[0], file_fd_, pipe->bytes, written)) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                writer_error_ = errno;
                aborted_ = true;
            }
            changed_.notify_all();
            return;
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            first_pipe_ = (first_pipe_ + 1) % pipe_count_;
            --pending_pipes_;
        }
        changed_.notify_all();
    }
}

void ReceivePipe::abort() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        aborted_ = true;
    }
    changed_.notify_all();
}

/*
 * The caller holds mutex_. Two pending pipes mean there's a queued tail
 * apart from the head the writer can drain. Only append to that tail.
 */
void ReceivePipe::pack_small_receive(Pipe& pipe) {
    if (pending_pipes_ < 2 || pipe.capacity <= 0) return;

    const size_t batch_size = std::min(static_cast<size_t>(pipe.capacity), WRITE_CHUNK_SIZE);
    if (pipe.bytes > batch_size / 2) return;

    const size_t last = (first_pipe_ + pending_pipes_ - 1) % pipe_count_;
    Pipe& tail = receive_pipes_[last];
    
    if (tail.capacity <= 0) return;

    const size_t tail_limit = std::min(static_cast<size_t>(tail.capacity), WRITE_CHUNK_SIZE);
    if (tail.bytes + pipe.bytes > tail_limit) return;

    ssize_t moved;
    do {
        moved = ::splice(pipe.fds[0], nullptr, tail.fds[1], nullptr,
                         pipe.bytes, SPLICE_F_NONBLOCK);
    } while (moved < 0 && errno == EINTR);
    if (moved <= 0) return;

    // Any suffix still in the receive pipe will be queued after the tail.
    tail.bytes += static_cast<size_t>(moved);
    pipe.bytes -= static_cast<size_t>(moved);
}

/*
 * Receive into an empty pipe. In relay mode tee() publishes the live bytes.
 * Give the pipe to the writer, packing small receives when it falls behind.
 */
ssize_t ReceivePipe::receive_to_file(int socket_fd, int file_fd, size_t count) {
    if (!valid_ || (relay_ && !writer_.joinable())) {
        errno = EINVAL;
        return -1;
    }

    Pipe* pipe;
    bool fallback;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        changed_.wait(lock, [&] {
            return aborted_ || pending_pipes_ < pipe_count_;
        });
        if (aborted_) {
            errno = writer_error_ ? writer_error_ : ECANCELED;
            return -1;
        }
        // Only this thread adds pipes. The writer moving the head leaves
        // the next free slot in the same place until this receive is queued.
        const size_t next = (first_pipe_ + pending_pipes_) % pipe_count_;
        pipe = &receive_pipes_[next];
        fallback = fallback_;
    }

    ssize_t pulled;
    do {
        pulled = ::splice(socket_fd, nullptr, pipe->fds[1], nullptr, count, 0);
    } while (pulled < 0 && errno == EINTR);
    if (pulled <= 0) return pulled;

    if (!relay_) {
        uint64_t written = 0;
        return write_part(pipe->fds[0], file_fd, static_cast<size_t>(pulled), written)
            ? pulled : -1;
    }

    if (pipe->capacity == 0) {
        pipe->capacity = ::fcntl(pipe->fds[1], F_GETPIPE_SZ);
    }

    ssize_t duplicated = 0;
    if (!fallback) {
        do {
            duplicated = ::tee(pipe->fds[0], forward_fds_[1],
                               static_cast<size_t>(pulled), SPLICE_F_NONBLOCK);
        } while (duplicated < 0 && errno == EINTR);
        if (duplicated < 0 && errno == EAGAIN) duplicated = 0;
        else if (duplicated <= 0) {
            if (duplicated == 0) errno = EIO;
            return -1;
        }
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        published_ += static_cast<uint64_t>(duplicated);
        if (!fallback_ && duplicated < pulled) {
            // tee() left the prefix in the receive pipe. Save the whole pipe
            // and use .part for the suffix starting at the published offset.
            fallback_ = true;
            fallback_offset_ = published_;
        }
        pipe->bytes = static_cast<size_t>(pulled);
        pack_small_receive(*pipe);
        if (pipe->bytes != 0) ++pending_pipes_;
    }
    changed_.notify_all();
    return pulled;
}

/**
 * @brief Forward data from the receive pipe to the specified socket.
 * 
 * This function attempts to forward up to `count` bytes from the receive pipe
 * to the given socket file descriptor. It blocks until the socket is ready for writing
 * or the operation is aborted.
 * 
 * @param socket_fd 
 * @param count 
 * @return ssize_t 
 */
ssize_t ReceivePipe::forward_to_socket(int socket_fd, size_t count) {
    if (!valid_ || !relay_) {
        errno = EINVAL;
        return -1;
    }

    size_t ready;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        /*
         * Wait for live bytes or a fallback request. Once the live pipe is
         * drained, return zero so the forwarder can switch to .part.
         */
        changed_.wait(lock, [&] {
            return aborted_ || published_ > forwarded_ || fallback_;
        });
        if (aborted_) {
            errno = ECANCELED;
            return -1;
        }
        if (published_ == forwarded_) return 0;
        ready = static_cast<size_t>(std::min<uint64_t>(count, published_ - forwarded_));
    }

    ssize_t n;
    do {
        // Attempt to forward data from the pipe to the socket. This may block until the socket is ready for writing.
        n = ::splice(forward_fds_[0], nullptr, socket_fd, nullptr, ready, 0);
    } while (n < 0 && errno == EINTR);

    if (n > 0) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            forwarded_ += static_cast<uint64_t>(n);
        }
        changed_.notify_all();
    }
    return n;
}

/*
 * Give the forwarder the exact offset where pipe forwarding stopped.
 */
bool ReceivePipe::fallback_offset(uint64_t& offset) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!fallback_) {
        return false;
    }
    offset = fallback_offset_;
    return true;
}

} // namespace flashshare
#endif
