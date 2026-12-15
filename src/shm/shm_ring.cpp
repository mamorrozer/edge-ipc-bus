#include "edge_ipc/shm/shm_ring.hpp"
#include "edge_ipc/common/time.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <unistd.h>

namespace edge_ipc {
namespace {

bool is_power_of_two(uint32_t x) noexcept {
    return x >= 2 && (x & (x - 1)) == 0;
}

}  // namespace

size_t ShmRingView::required_bytes(uint32_t capacity) noexcept {
    return sizeof(Header) + static_cast<size_t>(capacity) * sizeof(Cell);
}

ShmRingView ShmRingView::init(void* mem, uint32_t capacity) noexcept {
    if (mem == nullptr || !is_power_of_two(capacity)) {
        return ShmRingView(nullptr, nullptr);
    }
    auto* hdr = static_cast<Header*>(mem);
    auto* cells = reinterpret_cast<Cell*>(static_cast<uint8_t*>(mem) + sizeof(Header));

    hdr->capacity = capacity;
    hdr->mask = capacity - 1;
    hdr->reserved = 0;
    hdr->enqueue_pos.store(0, std::memory_order_relaxed);
    hdr->dequeue_pos.store(0, std::memory_order_relaxed);

    for (uint32_t i = 0; i < capacity; ++i) {
        cells[i].seq.store(i, std::memory_order_relaxed);
        cells[i].writer_pid.store(0, std::memory_order_relaxed);
        cells[i].lease_deadline_ns.store(0, std::memory_order_relaxed);
        cells[i].value = 0;
    }
    std::atomic_thread_fence(std::memory_order_release);
    hdr->magic = kMagic;
    return ShmRingView(hdr, cells);
}

ShmRingView ShmRingView::attach(void* mem) noexcept {
    if (mem == nullptr) {
        return ShmRingView(nullptr, nullptr);
    }
    auto* hdr = static_cast<Header*>(mem);
    const uint32_t magic = hdr->magic;
    std::atomic_thread_fence(std::memory_order_acquire);
    if (magic != kMagic || !is_power_of_two(hdr->capacity) ||
        hdr->mask != hdr->capacity - 1) {
        return ShmRingView(nullptr, nullptr);
    }
    auto* cells = reinterpret_cast<Cell*>(static_cast<uint8_t*>(mem) + sizeof(Header));
    return ShmRingView(hdr, cells);
}

bool ShmRingView::try_enqueue(uint64_t value, int64_t lease_ms) noexcept {
    if (!valid()) return false;

    const uint32_t mask = hdr_->mask;
    uint64_t pos = hdr_->enqueue_pos.load(std::memory_order_relaxed);

    for (;;) {
        Cell& cell = cells_[pos & mask];
        const uint64_t seq = cell.seq.load(std::memory_order_acquire);
        const int64_t diff = static_cast<int64_t>(seq) - static_cast<int64_t>(pos);

        if (diff == 0) {
            if (hdr_->enqueue_pos.compare_exchange_weak(
                    pos, pos + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
                const int32_t self_pid = static_cast<int32_t>(::getpid());
                const int64_t eff_lease = lease_ms > 0 ? lease_ms : 5000;
                const int64_t deadline = steady_ns() + eff_lease * 1000000LL;
                cell.writer_pid.store(self_pid, std::memory_order_relaxed);
                cell.lease_deadline_ns.store(deadline, std::memory_order_relaxed);
                cell.value = value;
                uint64_t expected_seq = pos;
                return cell.seq.compare_exchange_strong(
                    expected_seq, pos + 1,
                    std::memory_order_release, std::memory_order_relaxed);
            }
        } else if (diff < 0) {
            // Ring is full
            return false;
        } else {
            pos = hdr_->enqueue_pos.load(std::memory_order_relaxed);
        }
    }
}

bool ShmRingView::try_dequeue(uint64_t& value, size_t* skipped_orphans) noexcept {
    if (!valid()) return false;

    const uint32_t mask = hdr_->mask;
    const uint32_t cap = hdr_->capacity;

    for (;;) {
        uint64_t pos = hdr_->dequeue_pos.load(std::memory_order_relaxed);
        Cell& cell = cells_[pos & mask];
        const uint64_t seq = cell.seq.load(std::memory_order_acquire);
        const int64_t diff = static_cast<int64_t>(seq) - static_cast<int64_t>(pos + 1);

        if (diff == 0) {
            value = cell.value;
            cell.writer_pid.store(0, std::memory_order_relaxed);
            cell.lease_deadline_ns.store(0, std::memory_order_relaxed);
            cell.seq.store(pos + cap, std::memory_order_release);
            hdr_->dequeue_pos.store(pos + 1, std::memory_order_release);
            return true;
        }

        if (diff < 0) {
            const uint64_t enq = hdr_->enqueue_pos.load(std::memory_order_acquire);
            if (enq <= pos) {
                return false;  // Truly empty
            }
            // A writer claimed `pos` (enq > pos) but hasn't finished publishing `seq`.
            // Check if that writer died or its lease expired.
            const int32_t wpid = cell.writer_pid.load(std::memory_order_acquire);
            const int64_t deadline = cell.lease_deadline_ns.load(std::memory_order_acquire);
            const bool expired = (deadline > 0 && steady_ns() > deadline);
            const bool dead = (wpid > 0 && !is_pid_alive(wpid));
            if (dead || expired) {
                uint64_t expected_seq = pos;
                if (cell.seq.compare_exchange_strong(
                        expected_seq, pos + cap,
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    cell.writer_pid.store(0, std::memory_order_relaxed);
                    cell.lease_deadline_ns.store(0, std::memory_order_relaxed);
                    hdr_->dequeue_pos.store(pos + 1, std::memory_order_release);
                    if (skipped_orphans) {
                        ++(*skipped_orphans);
                    }
                    continue;
                }
                if (expected_seq == pos + 1) {
                    // Slow writer finished publishing just before we skipped it.
                    continue;
                }
            }
            return false;  // Writer is still alive and writing
        }

        return false;
    }
}

}  // namespace edge_ipc
