#pragma once

#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"
#include "edge_ipc/shm/memfd_region.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace edge_ipc {

/// Checks whether `pid` is alive and NOT a zombie ('Z' / 'X' in /proc/<pid>/stat).
bool is_pid_alive(int32_t pid) noexcept;

enum class SlotState : uint32_t {
    kFree = 0,
    kWriting = 1,
    kReady = 2,
    kReading = 3,
    kReclaiming = 4,
    kCommitting = 5,
};

struct alignas(64) ShmPoolHeader {
    uint32_t magic;
    uint32_t version;
    uint32_t slot_count;
    uint32_t slot_size;
    int64_t default_lease_ns;
    std::atomic<uint64_t> total_allocs;
    std::atomic<uint64_t> total_commits;
    std::atomic<uint64_t> total_reclaimed;
};

struct alignas(64) SlotMeta {
    std::atomic<uint64_t> state_gen;  // high 32: generation, low 32: SlotState
    std::atomic<int32_t> owner_pid;
    std::atomic<int64_t> lease_deadline_ns;
    std::atomic<uint32_t> ref_count;
    std::atomic<uint32_t> payload_len;
    std::atomic<uint32_t> payload_crc32;
    uint32_t reserved;
};

struct ShmSlotRef {
    uint32_t slot_idx{0};
    uint32_t generation{0};
    uint32_t payload_len{0};
    uint32_t payload_crc32{0};
};

class ShmPool;

struct WriteLease {
    uint32_t slot_idx{0};
    uint32_t generation{0};
    uint8_t* data{nullptr};
    size_t capacity{0};
    bool active{false};
};

struct ReadLease {
    uint32_t slot_idx{0};
    uint32_t generation{0};
    const uint8_t* data{nullptr};
    uint32_t len{0};
    uint32_t crc32{0};
    bool active{false};
};

/// Fixed-slot zero-copy shared memory pool backed by a single memfd region.
/// Supports generation-guarded ABA prevention and SIGKILL orphan reclamation.
class ShmPool : public NonCopyable {
public:
    static constexpr uint32_t kMagic = 0x4553484DU;  // "ESHM"
    static constexpr uint32_t kVersion = 1;

    static Result<std::shared_ptr<ShmPool>> create(const std::string& name,
                                                   uint32_t slot_count,
                                                   uint32_t slot_size,
                                                   int64_t default_lease_ms = 5000);

    static Result<std::shared_ptr<ShmPool>> attach(UniqueFd fd);

    int fd() const noexcept { return region_->fd(); }
    uint32_t slot_count() const noexcept { return slot_count_; }
    uint32_t slot_size() const noexcept { return slot_size_; }
    size_t region_bytes() const noexcept { return region_->size(); }

    uint64_t total_allocs() const noexcept {
        return header_->total_allocs.load(std::memory_order_relaxed);
    }
    uint64_t total_commits() const noexcept {
        return header_->total_commits.load(std::memory_order_relaxed);
    }
    uint64_t total_reclaimed() const noexcept {
        return header_->total_reclaimed.load(std::memory_order_relaxed);
    }

    /// Allocates a free slot for writing. Automatically reclaims orphans on pressure.
    Result<WriteLease> try_allocate(size_t required_len, int64_t lease_ms = 0);

    /// Commits written bytes and publishes the slot with `consumer_refs` reader references.
    Status commit(WriteLease& lease,
                  uint32_t actual_len,
                  uint32_t consumer_refs = 1,
                  bool compute_crc = false);

    /// Cancels an uncommitted write lease and returns the slot to FREE.
    void abort_write(WriteLease& lease);

    /// Acquires a read lease on a committed slot, verifying `expected_gen`.
    Result<ReadLease> acquire_read(uint32_t slot_idx,
                                   uint32_t expected_gen,
                                   int64_t lease_ms = 0);

    /// Releases a read lease; returns slot to FREE when ref_count reaches 0.
    void release_read(ReadLease& lease);

    /// Increments `count` references (used by broker for multi-subscriber fan-out).
    bool add_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count);

    /// Directly decrements `count` references (e.g. when a subscriber disconnects before reading).
    void drop_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count = 1);

    /// Scans all slots and reclaims any held by dead/zombie PIDs or expired leases.
    size_t reclaim_orphans(int64_t now_ns = 0);

    /// Reclaims all slots owned by `pid` immediately (called on peer disconnect).
    size_t reclaim_pid(int32_t pid);

    size_t count_free_slots() const noexcept;

private:
    ShmPool(std::unique_ptr<MemfdRegion> region,
            ShmPoolHeader* header,
            SlotMeta* metas,
            uint8_t* data_slab,
            uint32_t slot_count,
            uint32_t slot_size,
            int64_t default_lease_ns) noexcept;

    uint8_t* slot_ptr(uint32_t idx) noexcept;
    bool try_reclaim_slot(uint32_t idx, int64_t now_ns, int32_t target_pid);

    std::unique_ptr<MemfdRegion> region_;
    ShmPoolHeader* header_{nullptr};
    SlotMeta* metas_{nullptr};
    uint8_t* data_slab_{nullptr};
    uint32_t slot_count_{0};
    uint32_t slot_size_{0};
    int64_t default_lease_ns_{0};
    std::atomic<uint32_t> alloc_cursor_{0};
};

}  // namespace edge_ipc
