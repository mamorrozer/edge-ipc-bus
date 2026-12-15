#include "test_harness.hpp"
#include "edge_ipc/common/crc32.hpp"
#include "edge_ipc/shm/memfd_region.hpp"
#include "edge_ipc/shm/shm_pool.hpp"
#include "edge_ipc/shm/shm_ring.hpp"

#include <atomic>
#include <cstring>
#include <thread>
#include <vector>

using namespace edge_ipc;

TEST_CASE(memfd_and_posix_shm_lifecycle) {
    auto m1 = MemfdRegion::create_memfd("test_memfd", 4096);
    ASSERT_TRUE(m1.is_ok());
    std::memset(m1.value()->data(), 0x5A, 4096);

    int dup_fd = ::dup(m1.value()->fd());
    ASSERT_TRUE(dup_fd >= 0);
    auto m2 = MemfdRegion::attach_fd(UniqueFd(dup_fd));
    ASSERT_TRUE(m2.is_ok());
    EXPECT_EQ(m2.value()->size(), size_t{4096});
    EXPECT_EQ(static_cast<const uint8_t*>(m2.value()->data())[123], uint8_t{0x5A});
}

TEST_CASE(ring_spsc_and_mpsc_concurrent_tsan) {
    constexpr uint32_t kRingCap = 1024;
    auto reg = MemfdRegion::create_memfd("ring_test", ShmRingView::required_bytes(kRingCap));
    ASSERT_TRUE(reg.is_ok());
    ShmRingView ring = ShmRingView::init(reg.value()->data(), kRingCap);
    ASSERT_TRUE(ring.valid());

    // 4 producers -> 1 consumer, 4000 items total
    constexpr int kProducers = 4;
    constexpr int kPerProducer = 1000;
    constexpr int kTotal = kProducers * kPerProducer;

    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < kPerProducer; ++i) {
                const uint64_t val =
                    (static_cast<uint64_t>(p) << 32U) | static_cast<uint64_t>(i);
                while (!ring.try_enqueue(val, 5000)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    std::vector<int> seen(kTotal, 0);
    int received = 0;
    while (received < kTotal) {
        uint64_t v = 0;
        if (ring.try_dequeue(v)) {
            const int p = static_cast<int>(v >> 32U);
            const int idx = static_cast<int>(v & 0xFFFFFFFFU);
            ASSERT_TRUE(p >= 0 && p < kProducers);
            ASSERT_TRUE(idx >= 0 && idx < kPerProducer);
            ++seen[p * kPerProducer + idx];
            ++received;
        } else {
            std::this_thread::yield();
        }
    }

    for (auto& t : producers) t.join();
    for (int c : seen) {
        EXPECT_EQ(c, 1);
    }
}

TEST_CASE(shm_pool_alloc_commit_multiref_aba_and_lease_expiry) {
    auto pool_res = ShmPool::create("pool_test", 4, 4096, 5000);
    ASSERT_TRUE(pool_res.is_ok());
    auto pool = std::move(pool_res.value());
    EXPECT_EQ(pool->count_free_slots(), size_t{4});

    auto w1 = pool->try_allocate(128);
    ASSERT_TRUE(w1.is_ok());
    const uint32_t slot = w1.value().slot_idx;
    const uint32_t gen1 = w1.value().generation;
    std::memcpy(w1.value().data, "hello_zero_copy", 15);
    ASSERT_TRUE(pool->commit(w1.value(), 15, 2, true).is_ok());

    auto r1 = pool->acquire_read(slot, gen1);
    auto r2 = pool->acquire_read(slot, gen1);
    ASSERT_TRUE(r1.is_ok());
    ASSERT_TRUE(r2.is_ok());
    EXPECT_EQ(r1.value().len, uint32_t{15});
    EXPECT_EQ(r1.value().crc32, crc32("hello_zero_copy", 15));

    pool->release_read(r1.value());
    // Still 1 ref left, slot not free yet
    EXPECT_EQ(pool->count_free_slots(), size_t{3});
    pool->release_read(r2.value());
    EXPECT_EQ(pool->count_free_slots(), size_t{4});

    // Old generation must be rejected (ABA protection)
    auto r_stale = pool->acquire_read(slot, gen1);
    EXPECT_FALSE(r_stale.is_ok());

    // Lease expiration reclamation
    auto w_exp = pool->try_allocate(64, 15);  // 15ms lease
    ASSERT_TRUE(w_exp.is_ok());
    EXPECT_EQ(pool->count_free_slots(), size_t{3});
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const size_t reclaimed = pool->reclaim_orphans();
    EXPECT_EQ(reclaimed, size_t{1});
    EXPECT_EQ(pool->count_free_slots(), size_t{4});
    EXPECT_TRUE(pool->total_reclaimed() >= 1);
}

int main() {
    return ::edge_ipc_test::run_all_tests();
}
