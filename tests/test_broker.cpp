#include "test_harness.hpp"
#include "edge_ipc/broker/broker.hpp"
#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"

#include <atomic>
#include <cstring>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

namespace {

struct BrokerFixture {
    EventLoop loop;
    std::string uds_path;
    Broker broker;
    std::thread th;

    explicit BrokerFixture(BrokerOptions opts = {})
        : uds_path(opts.uds_path.empty()
                       ? ("/tmp/edge_ipc_test_broker_" + std::to_string(::getpid()) +
                          "_" + std::to_string(monotonic_ms()) + ".sock")
                       : opts.uds_path),
          broker(&loop, with_uds(std::move(opts), uds_path)) {}

    ~BrokerFixture() { stop(); }

    void start() {
        ASSERT_TRUE(broker.start().is_ok());
        th = std::thread([this]() { loop.run(); });
    }

    void stop() {
        if (th.joinable()) {
            loop.run_in_loop([this]() {
                broker.stop();
                loop.stop();
            });
            th.join();
        }
    }

private:
    static BrokerOptions with_uds(BrokerOptions o, const std::string& p) {
        o.uds_path = p;
        return o;
    }
};

}  // namespace

TEST_CASE(topic_router_wildcards) {
    EXPECT_TRUE(TopicRouter::match("sensor/cam/0", "sensor/cam/0"));
    EXPECT_FALSE(TopicRouter::match("sensor/cam/0", "sensor/cam/1"));
    EXPECT_TRUE(TopicRouter::match("sensor/+/0", "sensor/cam/0"));
    EXPECT_TRUE(TopicRouter::match("sensor/#", "sensor/cam/0/raw"));
    EXPECT_TRUE(TopicRouter::match("sensor/*", "sensor/cam/0"));
    EXPECT_TRUE(TopicRouter::match("*", "anything/here"));
    EXPECT_FALSE(TopicRouter::match("sensor/+/0", "sensor/cam/1"));
}

TEST_CASE(dual_uds_tcp_pubsub_and_wildcards) {
    Logger::instance().set_level(LogLevel::kOff);
    BrokerOptions opts;
    opts.enable_tcp = true;
    opts.tcp_port = 0;
    BrokerFixture fx(opts);
    fx.start();

    IpcClient uds_pub;
    IpcClient tcp_sub;
    ASSERT_TRUE(uds_pub.connect_uds(fx.uds_path, "uds-pub").is_ok());
    ASSERT_TRUE(tcp_sub.connect_tcp("127.0.0.1", fx.broker.tcp_port(), "tcp-sub").is_ok());

    std::atomic<int> hits{0};
    std::string last_msg;
    tcp_sub.set_message_callback([&](const std::string& topic, const uint8_t* data, size_t len) {
        if (topic == "robot/imu/accel") {
            last_msg.assign(reinterpret_cast<const char*>(data), len);
            hits.fetch_add(1, std::memory_order_release);
        }
    });

    uds_pub.start_async();
    tcp_sub.start_async();
    ASSERT_TRUE(tcp_sub.subscribe("robot/+/accel").is_ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    ASSERT_TRUE(uds_pub.publish("robot/imu/accel", "9.81").is_ok());
    ASSERT_TRUE(uds_pub.publish("robot/imu/gyro", "0.01").is_ok());

    const int64_t deadline = monotonic_ms() + 2000;
    while (hits.load(std::memory_order_acquire) < 1 && monotonic_ms() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(hits.load(), 1);
    EXPECT_EQ(last_msg, "9.81");
}

TEST_CASE(unary_rpc_happy_timeout_notfound_disconnect) {
    Logger::instance().set_level(LogLevel::kOff);
    BrokerFixture fx;
    fx.start();

    IpcClient srv;
    IpcClient cli;
    ASSERT_TRUE(srv.connect_uds(fx.uds_path, "rpc-srv").is_ok());
    ASSERT_TRUE(cli.connect_uds(fx.uds_path, "rpc-cli").is_ok());

    srv.start_async();
    cli.start_async();

    ASSERT_TRUE(srv.register_rpc("math.echo", [](const std::vector<uint8_t>& req) {
        return Result<std::vector<uint8_t>>(req);
    }).is_ok());

    ASSERT_TRUE(srv.register_rpc("math.slow", [](const std::vector<uint8_t>& req) {
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        return Result<std::vector<uint8_t>>(req);
    }).is_ok());

    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    // Happy path
    std::vector<uint8_t> req = {'o', 'k'};
    auto r1 = cli.call_rpc("math.echo", req, 1000);
    ASSERT_TRUE(r1.is_ok());
    EXPECT_EQ(r1.value(), req);

    // Not found
    auto r2 = cli.call_rpc("math.missing", req, 1000);
    EXPECT_FALSE(r2.is_ok());
    EXPECT_EQ(r2.status().code(), ErrorCode::kNotFound);

    // Timeout
    auto r3 = cli.call_rpc("math.slow", req, 40);
    EXPECT_FALSE(r3.is_ok());
    EXPECT_EQ(r3.status().code(), ErrorCode::kTimeout);

    // Disconnect mid-flight
    srv.stop();
    srv.disconnect();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    auto r4 = cli.call_rpc("math.echo", req, 500);
    EXPECT_FALSE(r4.is_ok());
}

TEST_CASE(slow_consumer_drop_oldest_and_healthy_sub) {
    Logger::instance().set_level(LogLevel::kOff);
    BrokerOptions opts;
    opts.write_high_watermark = 32 * 1024;
    opts.write_low_watermark = 8 * 1024;
    opts.max_outbound_bytes = 256 * 1024;
    opts.max_pending_pubsub = 4;
    opts.slow_policy = SlowConsumerPolicy::kDropOldest;
    BrokerFixture fx(opts);
    fx.start();

    IpcClient pub;
    IpcClient healthy;
    ASSERT_TRUE(pub.connect_uds(fx.uds_path, "fast-pub").is_ok());
    ASSERT_TRUE(healthy.connect_uds(fx.uds_path, "healthy-sub").is_ok());

    std::atomic<int> healthy_rx{0};
    healthy.set_message_callback([&](const std::string&, const uint8_t*, size_t) {
        healthy_rx.fetch_add(1, std::memory_order_relaxed);
    });
    pub.start_async();
    healthy.start_async();
    ASSERT_TRUE(healthy.subscribe("bulk/data").is_ok());

    // Raw stalled subscriber socket that never calls read()
    auto stalled_fd = connect_uds_socket(fx.uds_path, false);
    ASSERT_TRUE(stalled_fd.is_ok());
    {
        std::vector<uint8_t> hp;
        write_str_u16(hp, "stalled-sub");
        write_u32_le(hp, static_cast<uint32_t>(::getpid()));
        auto hf = FrameCodec::encode(FrameType::kHello, kFlagNone, 1, hp);
        std::vector<uint8_t> sp;
        write_str_u16(sp, "bulk/data");
        auto sf = FrameCodec::encode(FrameType::kSubscribe, kFlagNone, 2, sp);
        hf.insert(hf.end(), sf.begin(), sf.end());
        ssize_t wn = ::send(stalled_fd.value().get(), hf.data(), hf.size(), 0);
        ASSERT_TRUE(wn == static_cast<ssize_t>(hf.size()));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    std::vector<uint8_t> big(16 * 1024, 0x33);
    for (int i = 0; i < 60; ++i) {
        pub.publish("bulk/data", big.data(), static_cast<uint32_t>(big.size()));
    }

    const int64_t deadline = monotonic_ms() + 2000;
    while (healthy_rx.load(std::memory_order_relaxed) < 60 && monotonic_ms() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(healthy_rx.load(), 60);
    EXPECT_TRUE(fx.broker.metrics().messages_dropped_total.load() > 0);
}

TEST_CASE(zero_copy_shm_end_to_end_and_tcp_fallback) {
    Logger::instance().set_level(LogLevel::kOff);
    BrokerOptions opts;
    opts.enable_tcp = true;
    opts.tcp_port = 0;
    BrokerFixture fx(opts);
    fx.start();

    IpcClient prod;
    IpcClient uds_sub;
    IpcClient tcp_sub;
    ASSERT_TRUE(prod.connect_uds(fx.uds_path, "zc-prod").is_ok());
    ASSERT_TRUE(uds_sub.connect_uds(fx.uds_path, "zc-uds-sub").is_ok());
    ASSERT_TRUE(tcp_sub.connect_tcp("127.0.0.1", fx.broker.tcp_port(), "zc-tcp-sub").is_ok());

    std::atomic<int> uds_hits{0};
    std::atomic<int> tcp_hits{0};
    uds_sub.set_message_callback([&](const std::string&, const uint8_t* data, size_t len) {
        if (len == 8192 && data[0] == 0x7E && data[8191] == 0x7E) {
            uds_hits.fetch_add(1, std::memory_order_relaxed);
        }
    });
    tcp_sub.set_message_callback([&](const std::string&, const uint8_t* data, size_t len) {
        if (len == 8192 && data[0] == 0x7E && data[8191] == 0x7E) {
            tcp_hits.fetch_add(1, std::memory_order_relaxed);
        }
    });

    prod.start_async();
    uds_sub.start_async();
    tcp_sub.start_async();
    ASSERT_TRUE(uds_sub.subscribe("cam/frame").is_ok());
    ASSERT_TRUE(tcp_sub.subscribe("cam/frame").is_ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    auto pool_res = ShmPool::create("broker_zc_pool", 4, 16384);
    ASSERT_TRUE(pool_res.is_ok());
    auto pool = std::move(pool_res.value());
    ASSERT_TRUE(prod.register_shm_pool(99, pool).is_ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    auto wl = pool->try_allocate(8192);
    ASSERT_TRUE(wl.is_ok());
    std::memset(wl.value().data, 0x7E, 8192);
    const uint32_t slot = wl.value().slot_idx;
    const uint32_t gen = wl.value().generation;
    ASSERT_TRUE(pool->commit(wl.value(), 8192, 1, false).is_ok());
    ASSERT_TRUE(prod.publish_shm(99, "cam/frame", slot, gen, 8192).is_ok());

    const int64_t deadline = monotonic_ms() + 2000;
    while ((uds_hits.load() < 1 || tcp_hits.load() < 1) && monotonic_ms() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(uds_hits.load(), 1);
    EXPECT_EQ(tcp_hits.load(), 1);
    // Slot must return to FREE once UDS subscriber releases read lease
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(pool->count_free_slots(), size_t{4});
}

TEST_CASE(heartbeat_eviction_admin_and_prometheus_http) {
    Logger::instance().set_level(LogLevel::kOff);
    BrokerOptions opts;
    opts.heartbeat_timeout_ms = 120;
    opts.enable_metrics_http = true;
    opts.metrics_port = 0;
    BrokerFixture fx(opts);
    fx.start();

    // Silent client that never sends heartbeat -> evicted after ~120ms
    auto silent = connect_uds_socket(fx.uds_path, false);
    ASSERT_TRUE(silent.is_ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(220));
    EXPECT_TRUE(fx.broker.metrics().peer_evictions_total.load() >= 1);

    IpcClient ctl;
    ASSERT_TRUE(ctl.connect_uds(fx.uds_path, "ctl").is_ok());
    ctl.start_async();
    auto ping = ctl.admin_query("ping", 1000);
    ASSERT_TRUE(ping.is_ok());
    EXPECT_EQ(ping.value(), "pong");

    auto stats = ctl.admin_query("stats", 1000);
    ASSERT_TRUE(stats.is_ok());
    EXPECT_TRUE(stats.value().find("connected_peers") != std::string::npos);

    // HTTP GET /metrics
    auto hfd = connect_tcp_socket("127.0.0.1", fx.broker.metrics_port(), false);
    ASSERT_TRUE(hfd.is_ok());
    const char* req = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
    ASSERT_EQ(::send(hfd.value().get(), req, std::strlen(req), 0),
              static_cast<ssize_t>(std::strlen(req)));
    std::string resp;
    char buf[2048];
    for (;;) {
        ssize_t n = ::recv(hfd.value().get(), buf, sizeof(buf), 0);
        if (n <= 0) break;
        resp.append(buf, static_cast<size_t>(n));
    }
    EXPECT_TRUE(resp.find("200 OK") != std::string::npos);
    EXPECT_TRUE(resp.find("edge_ipc_connected_peers") != std::string::npos);
}

int main() {
    return ::edge_ipc_test::run_all_tests();
}
