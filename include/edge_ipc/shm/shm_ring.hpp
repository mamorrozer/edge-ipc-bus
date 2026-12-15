#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace edge_ipc {

/// Lock-free bounded SPSC/MPSC ring buffer suitable for placement in shared memory.
/// Uses explicit acquire/release ordering and per-cell crash metadata so a SIGKILL'd
/// producer never permanently stalls the consumer.
class ShmRingView {
public:
    static constexpr uint32_t kMagic = 0x4552494EU;  // "ERIN"

    struct alignas(64) Cell {
        std::atomic<uint64_t> seq;
        std::atomic<int32_t> writer_pid;
        std::atomic<int64_t> lease_deadline_ns;
        uint64_t value;
    };

    struct alignas(64) Header {
        uint32_t magic;
        uint32_t capacity;  // power of 2
        uint32_t mask;
        uint32_t reserved;
        alignas(64) std::atomic<uint64_t> enqueue_pos;
        alignas(64) std::atomic<uint64_t> dequeue_pos;
    };

    static size_t required_bytes(uint32_t capacity) noexcept;

    /// Initializes a ring in `mem` (capacity must be a power of 2 >= 2).
    static ShmRingView init(void* mem, uint32_t capacity) noexcept;

    /// Attaches to an already-initialized ring in `mem`.
    static ShmRingView attach(void* mem) noexcept;

    bool valid() const noexcept { return hdr_ != nullptr && cells_ != nullptr; }
    uint32_t capacity() const noexcept { return hdr_ ? hdr_->capacity : 0; }

    /// Enqueues a 64-bit token (e.g. packed slot_idx + generation).
    /// Safe for both SPSC and MPSC.
    bool try_enqueue(uint64_t value, int64_t lease_ms = 5000) noexcept;

    /// Dequeues a 64-bit token (single consumer).
    /// Automatically skips and recycles cells abandoned by a dead/timed-out writer.
    bool try_dequeue(uint64_t& value, size_t* skipped_orphans = nullptr) noexcept;

private:
    ShmRingView(Header* hdr, Cell* cells) noexcept : hdr_(hdr), cells_(cells) {}

    Header* hdr_{nullptr};
    Cell* cells_{nullptr};
};

}  // namespace edge_ipc
