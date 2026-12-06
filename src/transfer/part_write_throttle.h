#pragma once

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <thread>

// Test-only pacing for .part writes. The configured time is per MiB of
// bytes actually written, so different write sizes get the same rate limit.

namespace flashshare {

class PartWriteThrottle {
public:
    PartWriteThrottle() {
        const char* value = std::getenv("FLASHSHARE_TEST_PART_WRITE_US_PER_MIB");
        if (!value) return;

        char* end = nullptr;
        errno = 0;
        const unsigned long rate = std::strtoul(value, &end, 10);
        if (end != value && *end == '\0' && errno == 0 && rate <= 1000000) {
            microseconds_per_mib_ = rate;
        }
    }

    void before_write() const {
        if (microseconds_per_mib_ == 0) return;

        /*Allow small bursts instead of sleeping once for every short write.*/
        const auto now = Clock::now();
        if (next_write_ > now + std::chrono::microseconds(500)) {
            std::this_thread::sleep_until(next_write_);
        }
    }

    void wrote(size_t bytes) {
        if (microseconds_per_mib_ == 0 || bytes == 0) return;

        const auto now = Clock::now();
        if (next_write_ < now) next_write_ = now;

        constexpr uint64_t MIB = 1024 * 1024;
        const uint64_t scaled = static_cast<uint64_t>(bytes) * microseconds_per_mib_ + remainder_;
        next_write_ += std::chrono::microseconds(scaled / MIB);
        remainder_ = scaled % MIB;
    }

private:
    using Clock = std::chrono::steady_clock;

    unsigned long microseconds_per_mib_ = 0;
    uint64_t remainder_ = 0;
    Clock::time_point next_write_{};
};

}
