#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

namespace {

bool parse_host_port(const std::string& s, std::string& host, uint16_t& port) {
    auto pos = s.rfind(':');
    if (pos == std::string::npos) return false;
    host = s.substr(0, pos);
    port = static_cast<uint16_t>(std::atoi(s.substr(pos + 1).c_str()));
    return port > 0;
}

Status connect_client(IpcClient& cli,
                      const std::string& uds,
                      const std::string& tcp,
                      const std::string& name) {
    if (!tcp.empty()) {
        std::string h;
        uint16_t p = 0;
        if (!parse_host_port(tcp, h, p)) {
            return Status::error(ErrorCode::kInvalidArgument, "bad tcp");
        }
        return cli.connect_tcp(h, p, name);
    }
    return cli.connect_uds(uds, name);
}

}  // namespace

int main(int argc, char** argv) {
    Logger::instance().set_level(LogLevel::kOff);
    if (argc < 2) return 2;

    std::string role = argv[1];
    std::string uds = "/tmp/edge-ipc-bus.sock";
    std::string tcp;
    std::string topic = "chaos/topic";
    std::string method = "chaos.echo";
    uint32_t size = 1024;
    int count = 50;
    int expect = 50;
    int hold_ms = 500;
    int timeout_ms = 5000;
    int interval_us = 0;

    for (int i = 2; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--uds" && i + 1 < argc) uds = argv[++i];
        else if (a == "--tcp" && i + 1 < argc) tcp = argv[++i];
        else if (a == "--topic" && i + 1 < argc) topic = argv[++i];
        else if (a == "--method" && i + 1 < argc) method = argv[++i];
        else if (a == "--size" && i + 1 < argc) size = static_cast<uint32_t>(std::stoul(argv[++i]));
        else if (a == "--count" && i + 1 < argc) count = std::atoi(argv[++i]);
        else if (a == "--expect" && i + 1 < argc) expect = std::atoi(argv[++i]);
        else if (a == "--hold-ms" && i + 1 < argc) hold_ms = std::atoi(argv[++i]);
        else if (a == "--timeout-ms" && i + 1 < argc) timeout_ms = std::atoi(argv[++i]);
        else if (a == "--interval-us" && i + 1 < argc) interval_us = std::atoi(argv[++i]);
    }

    IpcClient cli;
    if (!connect_client(cli, uds, tcp, role + "-" + std::to_string(::getpid())).is_ok()) {
        return 3;
    }

    if (role == "pub_copy") {
        cli.start_async();
        std::vector<uint8_t> buf(size, 0x55);
        for (int i = 0; i < count; ++i) {
            if (!cli.publish(topic, buf.data(), size).is_ok()) return 4;
            if (interval_us > 0) usleep(static_cast<useconds_t>(interval_us));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        cli.stop();
        return 0;
    }

    if (role == "sub_copy") {
        std::atomic<int> rx{0};
        cli.set_message_callback([&](const std::string&, const uint8_t*, size_t) {
            rx.fetch_add(1, std::memory_order_relaxed);
        });
        cli.start_async();
        if (!cli.subscribe(topic).is_ok()) return 4;
        const int64_t deadline = monotonic_ms() + timeout_ms;
        while (rx.load(std::memory_order_relaxed) < expect && monotonic_ms() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        cli.stop();
        return rx.load() >= expect ? 0 : 5;
    }

    if (role == "sub_stalled") {
        // Subscribe without calling poll_once or start_async -> socket recv buffer fills
        if (!cli.subscribe(topic).is_ok()) return 4;
        std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));
        return 0;
    }

    if (role == "rpc_srv") {
        cli.start_async();
        if (!cli.register_rpc(method, [](const std::vector<uint8_t>& req) {
                return Result<std::vector<uint8_t>>(req);
            }).is_ok()) {
            return 4;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));
        cli.stop();
        return 0;
    }

    if (role == "rpc_cli") {
        cli.start_async();
        std::vector<uint8_t> req = {'p', 'i', 'n', 'g'};
        for (int i = 0; i < count; ++i) {
            auto r = cli.call_rpc(method, req, 2000);
            if (!r.is_ok() || r.value() != req) return 5;
        }
        cli.stop();
        return 0;
    }

    if (role == "shm_prod_hold") {
        cli.start_async();
        auto pool_res = ShmPool::create("chaos_pool", 16, 4096, 60000);
        if (!pool_res.is_ok()) return 4;
        auto pool = std::move(pool_res.value());
        const uint64_t pool_id = static_cast<uint64_t>(::getpid());
        if (!cli.register_shm_pool(pool_id, pool).is_ok()) return 5;

        // Allocate 6 slots and intentionally hold them in WRITING state + publish 4
        for (int i = 0; i < 6; ++i) {
            auto wl = pool->try_allocate(1024);
            if (wl.is_ok()) {
                wl.value().active = false;
            }
        }
        for (int i = 0; i < 4; ++i) {
            auto wl = pool->try_allocate(1024);
            if (wl.is_ok()) {
                std::memset(wl.value().data, 0xAA, 1024);
                uint32_t s = wl.value().slot_idx;
                uint32_t g = wl.value().generation;
                if (pool->commit(wl.value(), 1024, 1, false).is_ok()) {
                    cli.publish_shm(pool_id, topic, s, g, 1024);
                }
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));
        cli.stop();
        return 0;
    }

    if (role == "shm_prod_clean") {
        cli.start_async();
        auto pool_res = ShmPool::create("chaos_clean", 8, 4096, 5000);
        if (!pool_res.is_ok()) return 4;
        auto pool = std::move(pool_res.value());
        const uint64_t pool_id = static_cast<uint64_t>(::getpid()) + 100000ULL;
        if (!cli.register_shm_pool(pool_id, pool).is_ok()) return 5;
        std::this_thread::sleep_for(std::chrono::milliseconds(30));

        for (int i = 0; i < count; ++i) {
            WriteLease wl;
            const int64_t deadline = monotonic_ms() + 2000;
            while (monotonic_ms() < deadline) {
                auto r = pool->try_allocate(1024);
                if (r.is_ok()) {
                    wl = std::move(r.value());
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            if (!wl.active) return 6;
            std::memset(wl.data, 0x42, 1024);
            uint32_t s = wl.slot_idx;
            uint32_t g = wl.generation;
            if (!pool->commit(wl, 1024, 1, false).is_ok()) return 7;
            if (!cli.publish_shm(pool_id, topic, s, g, 1024).is_ok()) return 8;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        cli.stop();
        return 0;
    }

    if (role == "shm_sub") {
        std::atomic<int> rx{0};
        cli.set_message_callback([&](const std::string&, const uint8_t*, size_t len) {
            if (len == 1024) rx.fetch_add(1, std::memory_order_relaxed);
        });
        cli.start_async();
        if (!cli.subscribe(topic).is_ok()) return 4;
        const int64_t deadline = monotonic_ms() + timeout_ms;
        while (rx.load(std::memory_order_relaxed) < expect && monotonic_ms() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        cli.stop();
        return rx.load() >= expect ? 0 : 5;
    }

    return 2;
}
