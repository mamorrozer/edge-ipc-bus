#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace edge_ipc {

/// Compacting contiguous byte buffer with watermark tracking for backpressure.
class ByteBuffer {
public:
    explicit ByteBuffer(size_t initial_capacity = 4096,
                        size_t max_capacity = 64 * 1024 * 1024);

    size_t readable_bytes() const noexcept { return write_pos_ - read_pos_; }
    size_t writable_bytes() const noexcept { return buf_.size() - write_pos_; }
    size_t capacity() const noexcept { return buf_.size(); }
    size_t max_capacity() const noexcept { return max_capacity_; }
    bool empty() const noexcept { return readable_bytes() == 0; }

    const uint8_t* read_ptr() const noexcept { return buf_.data() + read_pos_; }
    uint8_t* write_ptr() noexcept { return buf_.data() + write_pos_; }

    /// Ensures at least `len` writable bytes are available (compacting or growing).
    /// Returns false if growing would exceed `max_capacity_`.
    bool ensure_writable(size_t len);

    /// Advances write cursor after writing directly into `write_ptr()`.
    void commit_write(size_t len) noexcept;

    /// Appends data into buffer. Returns false if `max_capacity_` would be exceeded.
    bool append(const void* data, size_t len);
    bool append(const std::string& s) { return append(s.data(), s.size()); }

    /// Consumes `len` bytes from the front (clamped to `readable_bytes()`).
    void consume(size_t len) noexcept;

    /// Clears all readable data without shrinking capacity.
    void clear() noexcept {
        read_pos_ = 0;
        write_pos_ = 0;
    }

    /// Compacts unread bytes to the front of internal storage.
    void compact() noexcept;

    void set_watermarks(size_t high_watermark, size_t low_watermark) noexcept {
        high_watermark_ = high_watermark;
        low_watermark_ = low_watermark;
    }

    size_t high_watermark() const noexcept { return high_watermark_; }
    size_t low_watermark() const noexcept { return low_watermark_; }

    bool above_high_watermark() const noexcept {
        return high_watermark_ > 0 && readable_bytes() >= high_watermark_;
    }

    bool below_low_watermark() const noexcept {
        return readable_bytes() <= low_watermark_;
    }

private:
    std::vector<uint8_t> buf_;
    size_t read_pos_{0};
    size_t write_pos_{0};
    size_t max_capacity_;
    size_t high_watermark_{0};
    size_t low_watermark_{0};
};

}  // namespace edge_ipc
