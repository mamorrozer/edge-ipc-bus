#include "test_harness.hpp"
#include "edge_ipc/common/crc32.hpp"
#include "edge_ipc/common/time.hpp"
#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/reactor/transport.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <csignal>
#include <cstring>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

TEST_CASE(multiprocess_scm_rights_zero_copy_transfer) {
    auto pool_res = ShmPool::create("mp_zc", 8, 64 * 1024, 5000);
    ASSERT_TRUE(pool_res.is_ok());
    auto pool = std::move(pool_res.value());

    const std::string uds_path =
        "/tmp/edge_ipc_mp_zc_" + std::to_string(::getpid()) + ".sock";

    EventLoop loop;
    std::shared_ptr<Connection> srv_conn;
    Listener listener(&loop, [&](UniqueFd cfd, bool is_uds) {
        srv_conn = std::make_shared<Connection>(&loop, std::move(cfd), is_uds);
        srv_conn->start();
    });
    ASSERT_TRUE(listener.listen_uds(uds_path).is_ok());

    pid_t pid = ::fork();
    ASSERT_TRUE(pid >= 0);

    if (pid == 0) {
        // Child consumer (must NOT touch parent's listener or epoll)
        auto cfd = connect_uds_socket(uds_path, true);
        if (!cfd.is_ok()) _exit(2);

        EventLoop child_loop;
        auto conn = std::make_shared<Connection>(&child_loop, std::move(cfd.value()), true);
        int exit_code = 1;

        conn->set_frame_callback([&](const std::shared_ptr<Connection>&, Frame&& f, UniqueFd fd) {
            if (f.header.type != FrameType::kShmNotify || !fd.valid() || f.payload.size() < 12) {
                exit_code = 3;
                child_loop.stop();
                return;
            }
            const uint8_t* p = f.payload.data();
            size_t rem = f.payload.size();
            uint32_t slot = 0, gen = 0, len = 0;
            if (!read_u32_le(p, rem, slot) || !read_u32_le(p, rem, gen) ||
                !read_u32_le(p, rem, len)) {
                exit_code = 4;
                child_loop.stop();
                return;
            }
            auto attached = ShmPool::attach(std::move(fd));
            if (!attached.is_ok()) {
                exit_code = 5;
                child_loop.stop();
                return;
            }
            auto rl = attached.value()->acquire_read(slot, gen);
            if (!rl.is_ok() || rl.value().len != len || len != 32768) {
                exit_code = 6;
                child_loop.stop();
                return;
            }
            bool match = true;
            for (uint32_t i = 0; i < len; ++i) {
                if (rl.value().data[i] != static_cast<uint8_t>(i & 0xFFU)) {
                    match = false;
                    break;
                }
            }
            attached.value()->release_read(rl.value());
            exit_code = match ? 0 : 7;
            child_loop.stop();
        });
        conn->start();
        child_loop.run_after(3000, [&]() { child_loop.stop(); });
        child_loop.run();
        _exit(exit_code);
    }

    // Parent waits for child connection with bounded deadline
    const int64_t connect_deadline = monotonic_ms() + 3000;
    int status = 0;
    bool child_exited_early = false;
    while (!srv_conn && monotonic_ms() < connect_deadline) {
        loop.poll_once(10);
        if (::waitpid(pid, &status, WNOHANG) > 0) {
            child_exited_early = true;
            break;
        }
    }
    if (child_exited_early || !srv_conn) {
        if (!child_exited_early) {
            ::kill(pid, SIGKILL);
            ::waitpid(pid, &status, 0);
        }
        listener.stop();
        ASSERT_TRUE(srv_conn != nullptr);
    }

    auto wl = pool->try_allocate(32768);
    ASSERT_TRUE(wl.is_ok());
    for (uint32_t i = 0; i < 32768; ++i) {
        wl.value().data[i] = static_cast<uint8_t>(i & 0xFFU);
    }
    const uint32_t slot = wl.value().slot_idx;
    const uint32_t gen = wl.value().generation;
    ASSERT_TRUE(pool->commit(wl.value(), 32768, 1, true).is_ok());

    std::vector<uint8_t> meta;
    write_u32_le(meta, slot);
    write_u32_le(meta, gen);
    write_u32_le(meta, 32768);
    ASSERT_TRUE(srv_conn
                    ->send_frame(FrameType::kShmNotify, kFlagZeroCopy, 1, meta, pool->fd())
                    .is_ok());

    const int64_t wait_deadline = monotonic_ms() + 3000;
    bool reaped = false;
    while (monotonic_ms() < wait_deadline) {
        loop.poll_once(10);
        if (::waitpid(pid, &status, WNOHANG) > 0) {
            reaped = true;
            break;
        }
    }
    if (!reaped) {
        ::kill(pid, SIGKILL);
        ::waitpid(pid, &status, 0);
    }
    EXPECT_TRUE(reaped);
    EXPECT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(pool->count_free_slots(), size_t{8});

    srv_conn->close();
    listener.stop();
}

TEST_CASE(sigkill_producer_orphan_slot_reclamation) {
    auto pool_res = ShmPool::create("mp_kill_prod", 4, 4096, 60000);
    ASSERT_TRUE(pool_res.is_ok());
    auto pool = std::move(pool_res.value());

    int pfd[2]{-1, -1};
    ASSERT_EQ(::pipe(pfd), 0);

    pid_t pid = ::fork();
    ASSERT_TRUE(pid >= 0);
    if (pid == 0) {
        ::close(pfd[0]);
        // Child allocates all 4 slots and holds them in WRITING state, then waits to be SIGKILLed
        for (int i = 0; i < 4; ++i) {
            auto wl = pool->try_allocate(128);
            if (!wl.is_ok()) _exit(2);
            wl.value().active = false;  // intentionally leak without aborting
        }
        char sig = 'R';
        ssize_t n = ::write(pfd[1], &sig, 1);
        (void)n;
        ::close(pfd[1]);
        for (;;) ::pause();
    }

    ::close(pfd[1]);
    char ch = 0;
    ASSERT_EQ(::read(pfd[0], &ch, 1), ssize_t{1});
    ::close(pfd[0]);

    EXPECT_EQ(pool->count_free_slots(), size_t{0});

    // Kill child with SIGKILL without waitpid yet -> child becomes zombie ('Z')
    ::kill(pid, SIGKILL);
    const int64_t dead_deadline = monotonic_ms() + 500;
    while (is_pid_alive(pid) && monotonic_ms() < dead_deadline) {
        usleep(5000);
    }
    EXPECT_FALSE(is_pid_alive(pid));

    // Even before waitpid(), try_allocate must detect dead/zombie PID and reclaim!
    auto w_after = pool->try_allocate(256);
    EXPECT_TRUE(w_after.is_ok());
    if (w_after.is_ok()) {
        pool->abort_write(w_after.value());
    }
    EXPECT_EQ(pool->count_free_slots(), size_t{4});
    EXPECT_EQ(pool->total_reclaimed(), uint64_t{4});

    int st = 0;
    ::waitpid(pid, &st, 0);
}

TEST_CASE(sigkill_consumer_reading_orphan_reclamation) {
    auto pool_res = ShmPool::create("mp_kill_cons", 2, 4096, 60000);
    ASSERT_TRUE(pool_res.is_ok());
    auto pool = std::move(pool_res.value());

    auto wl = pool->try_allocate(64);
    ASSERT_TRUE(wl.is_ok());
    const uint32_t slot = wl.value().slot_idx;
    const uint32_t gen = wl.value().generation;
    ASSERT_TRUE(pool->commit(wl.value(), 64, 1, false).is_ok());

    int pfd[2]{-1, -1};
    ASSERT_EQ(::pipe(pfd), 0);

    pid_t pid = ::fork();
    ASSERT_TRUE(pid >= 0);
    if (pid == 0) {
        ::close(pfd[0]);
        auto rl = pool->acquire_read(slot, gen);
        if (!rl.is_ok()) _exit(2);
        rl.value().active = false;
        char sig = 'R';
        ssize_t n = ::write(pfd[1], &sig, 1);
        (void)n;
        ::close(pfd[1]);
        for (;;) ::pause();
    }

    ::close(pfd[1]);
    char ch = 0;
    ASSERT_EQ(::read(pfd[0], &ch, 1), ssize_t{1});
    ::close(pfd[0]);

    ::kill(pid, SIGKILL);
    int st = 0;
    ::waitpid(pid, &st, 0);

    EXPECT_EQ(pool->reclaim_orphans(), size_t{1});
    EXPECT_EQ(pool->count_free_slots(), size_t{2});
}

int main() {
    return ::edge_ipc_test::run_all_tests();
}
