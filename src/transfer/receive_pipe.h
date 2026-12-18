#pragma once

#include "transfer/part_write_throttle.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <condition_variable>
#include <mutex>
#include <sys/types.h>
#include <functional>
#include <thread>

// Linux pipes used by the unencrypted receiver. A relay tees incoming bytes
// to the downstream and hands the receive pipe to a separate .part writer.
// If the downstream pipe fills, forwarding continues from written .part bytes.

namespace flashshare {

#ifdef __linux__
/**
 * A receive pipe used for live relay mode in the unencrypted receiver.
 * It allows incoming file data to be received directly into the file descriptor
 * while simultaneously supporting forwarding to another socket.
 */
class ReceivePipe {
public:
    using WrittenCallback = std::function<bool(uint64_t)>;

    explicit ReceivePipe(bool relay);
    ~ReceivePipe();

    ReceivePipe(const ReceivePipe&) = delete;
    ReceivePipe& operator=(const ReceivePipe&) = delete;

    bool valid() const { return valid_; }
    ssize_t receive_to_file(int socket_fd, int file_fd, size_t count);
    ssize_t forward_to_socket(int socket_fd, size_t count);
    bool fallback_offset(uint64_t& offset);
    bool start_writer(int file_fd, WrittenCallback on_written);
    bool finish_writer();
    void abort();

private:
    struct Pipe {
        int fds[2]{-1, -1};
        size_t bytes = 0;
        int capacity = 0;
    };

    void write_file();
    void close_receive_pipes();
    void pack_small_receive(Pipe& pipe);
    bool write_part(int pipe_fd, int file_fd, size_t bytes, uint64_t& written);

    // One active receive and up to sixteen more pipes waiting on the writer.
    static constexpr size_t PIPE_COUNT = 17;
    static constexpr size_t WRITE_CHUNK_SIZE = 256 * 1024;
    std::array<Pipe, PIPE_COUNT> receive_pipes_;
    size_t pipe_count_;
    size_t first_pipe_ = 0;
    size_t pending_pipes_ = 0;
    int forward_fds_[2]{-1, -1};
    int file_fd_ = -1; // owned by CheckpointWorker
    bool relay_ = false;
    bool valid_ = false;
    PartWriteThrottle test_write_throttle_;
    std::thread writer_;
    WrittenCallback on_written_;
    bool writer_closed_ = false;
    int writer_error_ = 0;
    std::mutex mutex_;
    std::condition_variable changed_;    // Condition variable to signal changes in published or forwarded state
    uint64_t published_ = 0;
    uint64_t forwarded_ = 0;
    uint64_t fallback_offset_ = 0;
    bool fallback_ = false;
    bool aborted_ = false;
};
#endif

} // namespace flashshare
