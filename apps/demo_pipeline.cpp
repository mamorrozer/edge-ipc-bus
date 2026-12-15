#include "edge_ipc/broker/broker.hpp"
#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <atomic>
#include <cstring>
#include <iostream>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

int main() {
    Logger::instance().set_level(LogLevel::kWarn);
    const std::string uds_path =
        "/tmp/edge_ipc_demo_" + std::to_string(::getpid()) + ".sock";

    EventLoop broker_loop;
    BrokerOptions opts;
    opts.uds_path = uds_path;
    opts.enable_tcp = true;
    opts.tcp_port = 0;

    Broker broker(&broker_loop, opts);
    if (!broker.start().is_ok()) {
        std::cerr << "Failed to start demo broker\n";
        return 1;
    }
    std::thread broker_thread([&]() { broker_loop.run(); });

    IpcClient sub;
    IpcClient rpc_srv;
    IpcClient prod;

    std::atomic<int> frames_rx{0};
    sub.set_message_callback([&](const std::string& topic, const uint8_t* data, size_t len) {
        (void)topic;
        (void)data;
        if (len == 65536) {
            frames_rx.fetch_add(1, std::memory_order_relaxed);
        }
    });

    if (!sub.connect_uds(uds_path, "camera-viewer").is_ok() ||
        !sub.subscribe("sensor/camera/#").is_ok()) {
        std::cerr << "Subscriber setup failed\n";
        return 1;
    }
    sub.start_async();

    if (!rpc_srv.connect_tcp("127.0.0.1", broker.tcp_port(), "config-svc").is_ok() ||
        !rpc_srv.register_rpc("camera.get_exposure", [](const std::vector<uint8_t>&) {
            std::string val = "12000us";
            return Result<std::vector<uint8_t>>(std::vector<uint8_t>(val.begin(), val.end()));
        }).is_ok()) {
        std::cerr << "RPC server setup failed\n";
        return 1;
    }
    rpc_srv.start_async();

    if (!prod.connect_uds(uds_path, "camera-driver").is_ok()) {
        std::cerr << "Producer connect failed\n";
        return 1;
    }
    prod.start_async();

    auto pool_res = ShmPool::create("demo_cam_pool", 8, 65536);
    if (!pool_res.is_ok()) {
        std::cerr << "ShmPool create failed\n";
        return 1;
    }
    auto pool = std::move(pool_res.value());
    if (!prod.register_shm_pool(1, pool).is_ok()) {
        std::cerr << "register_shm_pool failed\n";
        return 1;
    }

    auto rpc_res = prod.call_rpc("camera.get_exposure", {}, 2000);
    if (rpc_res.is_ok()) {
        std::string exp(rpc_res.value().begin(), rpc_res.value().end());
        std::cout << "[RPC] camera.get_exposure -> " << exp << "\n";
    }

    for (int i = 0; i < 20; ++i) {
        auto wl = pool->try_allocate(65536);
        if (wl.is_ok()) {
            std::memset(wl.value().data, i & 0xFF, 65536);
            uint32_t slot = wl.value().slot_idx;
            uint32_t gen = wl.value().generation;
            if (pool->commit(wl.value(), 65536, 1, false).is_ok()) {
                prod.publish_shm(1, "sensor/camera/front", slot, gen, 65536);
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    auto stats = prod.admin_query("stats", 2000);
    std::cout << "[Zero-Copy] frames_rx=" << frames_rx.load() << "\n";
    if (stats.is_ok()) {
        std::cout << "[Broker Stats] " << stats.value() << "\n";
    }

    prod.stop();
    prod.disconnect();
    rpc_srv.stop();
    rpc_srv.disconnect();
    sub.stop();
    sub.disconnect();

    broker_loop.run_in_loop([&]() {
        broker.stop();
        broker_loop.stop();
    });
    broker_thread.join();
    return 0;
}
