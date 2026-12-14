#include "test_harness.hpp"
#include "edge_ipc/common/time.hpp"
#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/reactor/transport.hpp"

#include <atomic>
#include <csignal>
#include <cstring>
#include <string>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

TEST_CASE(cross_thread_eventfd_wakeup) {
    EventLoop loop;
    std::atomic<int> count{0};

    std::thread t([&]() {
        for (int i = 0; i < 10; ++i) {
            loop.queue_in_loop([&]() {
                if (count.fetch_add(1, std::memory_order_acq_rel) + 1 == 10) {
                    loop.stop();
                }
            });
        }
    });

    loop.run();
    t.join();
    EXPECT_EQ(count.load(), 10);
}

TEST_CASE(timerfd_once_periodic_cancel) {
    EventLoop loop;
    int periodic_hits = 0;
    bool once_hit = false;
    bool cancelled_hit = false;

    TimerId cancel_id = loop.run_after(20, [&]() { cancelled_hit = true; });
    EXPECT_TRUE(loop.cancel_timer(cancel_id));

    TimerId periodic_id = loop.run_every(10, [&]() { ++periodic_hits; });
    loop.run_after(55, [&]() {
        once_hit = true;
        loop.cancel_timer(periodic_id);
        loop.stop();
    });

    const int64_t t0 = monotonic_ms();
    loop.run();
    const int64_t elapsed = monotonic_ms() - t0;

    EXPECT_TRUE(once_hit);
    EXPECT_FALSE(cancelled_hit);
    EXPECT_TRUE(periodic_hits >= 3);
    EXPECT_TRUE(elapsed >= 40 && elapsed < 1000);
}

TEST_CASE(signalfd_graceful_sigterm) {
    EventLoop loop;
    int got_sig = 0;
    ASSERT_TRUE(loop.enable_signal_shutdown([&](int sig) { got_sig = sig; }).is_ok());

    loop.run_after(15, []() { ::kill(::getpid(), SIGTERM); });
    loop.run();

    EXPECT_EQ(got_sig, SIGTERM);
    loop.disable_signal_shutdown();
}

TEST_CASE(uds_and_tcp_echo_with_scm_rights) {
    EventLoop loop;
    const std::string uds_path =
        "/tmp/edge_ipc_test_reactor_" + std::to_string(::getpid()) + ".sock";

    std::shared_ptr<Connection> server_conn;
    Listener uds_listener(&loop, [&](UniqueFd cfd, bool is_uds) {
        server_conn = std::make_shared<Connection>(&loop, std::move(cfd), is_uds);
        server_conn->set_frame_callback(
            [](const std::shared_ptr<Connection>& c, Frame&& f, UniqueFd fd) {
                c->send_frame(f.header.type, f.header.flags, f.header.req_id, f.payload,
                              fd.valid() ? fd.get() : -1);
            });
        server_conn->start();
    });
    ASSERT_TRUE(uds_listener.listen_uds(uds_path).is_ok());

    auto cfd_res = connect_uds_socket(uds_path, true);
    ASSERT_TRUE(cfd_res.is_ok());
    auto client_conn = std::make_shared<Connection>(&loop, std::move(cfd_res.value()), true);

    bool got_echo = false;
    std::string echoed_mem;
    client_conn->set_frame_callback(
        [&](const std::shared_ptr<Connection>&, Frame&& f, UniqueFd fd) {
            EXPECT_EQ(f.header.req_id, uint64_t{42});
            EXPECT_TRUE(fd.valid());
            if (fd.valid()) {
                char buf[32]{};
                ::lseek(fd.get(), 0, SEEK_SET);
                ssize_t n = ::read(fd.get(), buf, sizeof(buf) - 1);
                if (n > 0) echoed_mem.assign(buf, static_cast<size_t>(n));
            }
            got_echo = true;
            loop.stop();
        });
    client_conn->start();

    UniqueFd mfd(::memfd_create("reactor_fd_test", MFD_CLOEXEC));
    ASSERT_TRUE(mfd.valid());
    const char* msg = "zero_copy_hello";
    ASSERT_EQ(::write(mfd.get(), msg, std::strlen(msg)),
              static_cast<ssize_t>(std::strlen(msg)));

    const std::string payload = "ping";
    ASSERT_TRUE(client_conn
                    ->send_frame(FrameType::kPublish, kFlagZeroCopy, 42,
                                 payload.data(), static_cast<uint32_t>(payload.size()),
                                 mfd.get())
                    .is_ok());

    loop.run_after(2000, [&]() { loop.stop(); });
    loop.run();

    EXPECT_TRUE(got_echo);
    EXPECT_EQ(echoed_mem, "zero_copy_hello");

    client_conn->close();
    if (server_conn) server_conn->close();
    uds_listener.stop();
}

TEST_CASE(write_buffer_high_low_watermark_backpressure) {
    int sv[2]{-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sv), 0);
    UniqueFd rfd(sv[1]);

    EventLoop loop;
    ConnectionOptions opts;
    opts.write_high_watermark = 64 * 1024;
    opts.write_low_watermark = 16 * 1024;
    opts.max_outbound_bytes = 2 * 1024 * 1024;

    auto writer = std::make_shared<Connection>(&loop, UniqueFd(sv[0]), true, opts);
    bool hit_high = false;
    bool hit_low = false;

    writer->set_high_watermark_callback([&](const std::shared_ptr<Connection>&, size_t bytes) {
        EXPECT_TRUE(bytes >= opts.write_high_watermark);
        hit_high = true;
    });
    writer->set_low_watermark_callback([&](const std::shared_ptr<Connection>&, size_t bytes) {
        EXPECT_TRUE(bytes <= opts.write_low_watermark);
        hit_low = true;
        loop.stop();
    });
    writer->start();

    // Send 1 MB in 64 KB chunks while reader is paused -> triggers high watermark.
    std::vector<uint8_t> chunk(64 * 1024, 0xAB);
    for (int i = 0; i < 16; ++i) {
        Status st = writer->send_frame(FrameType::kPublish, kFlagNone, static_cast<uint64_t>(i),
                                       chunk);
        if (!st.is_ok()) break;
    }
    EXPECT_TRUE(hit_high);

    // Attach reader to drain socket -> triggers low watermark.
    loop.add_fd(rfd.get(), EPOLLIN, [&](uint32_t) {
        char buf[32768];
        while (::read(rfd.get(), buf, sizeof(buf)) > 0) {
        }
    });

    loop.run_after(2000, [&]() { loop.stop(); });
    loop.run();

    EXPECT_TRUE(hit_low);
    loop.remove_fd(rfd.get());
    writer->close();
}

int main() {
    return ::edge_ipc_test::run_all_tests();
}
