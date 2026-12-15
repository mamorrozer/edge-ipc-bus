#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <algorithm>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

namespace {

pid_t spawn_broker(const std::string& broker_bin, const std::string& uds) {
    pid_t pid = ::fork();
    if (pid == 0) {
        ::execl(broker_bin.c_str(), broker_bin.c_str(),
                "--uds", uds.c_str(),
                "--high-watermark", "16777216",
                "--max-outbound", "67108864",
                "--log-level", "off",
                nullptr);
        _exit(127);
    }
    const int64_t deadline = monotonic_ms() + 3000;
    while (monotonic_ms() < deadline) {
        IpcClient c;
        if (c.connect_uds(uds, "bench-probe").is_ok()) {
            auto r = c.admin_query("ping", 500);
            if (r.is_ok() && r.value() == "pong") return pid;
        }
        usleep(10000);
    }
    return pid;
}

long read_vmhwm_kib(pid_t pid) {
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/%d/status", static_cast<int>(pid));
    FILE* fp = std::fopen(path, "r");
    if (!fp) return 0;
    char line[256];
    long hwm = 0;
    while (std::fgets(line, sizeof(line), fp)) {
        if (std::strncmp(line, "VmHWM:", 6) == 0) {
            hwm = std::atol(line + 6);
            break;
        }
    }
    std::fclose(fp);
    return hwm;
}

struct BenchCaseResult {
    std::string mode;
    uint32_t payload_bytes{0};
    int count{0};
    double elapsed_ms{0};
    double throughput_mb_s{0};
    double msg_per_sec{0};
    double p50_us{0};
    double p95_us{0};
    double p99_us{0};
    double max_us{0};
    long broker_peak_rss_kib{0};
    long producer_peak_rss_kib{0};
    long consumer_peak_rss_kib{0};
};

BenchCaseResult run_case(const std::string& broker_bin,
                         const std::string& mode,
                         uint32_t payload_bytes,
                         int warmup,
                         int measured) {
    BenchCaseResult res;
    res.mode = mode;
    res.payload_bytes = payload_bytes;
    res.count = measured;

    const std::string uds = "/tmp/edge_bench_" + mode + "_" +
                            std::to_string(payload_bytes) + "_" +
                            std::to_string(::getpid()) + ".sock";
    pid_t broker = spawn_broker(broker_bin, uds);

    int pipe_sub_ready[2]{-1, -1};
    int pipe_sub_done[2]{-1, -1};
    if (::pipe(pipe_sub_ready) != 0 || ::pipe(pipe_sub_done) != 0) {
        _exit(1);
    }

    const int total = warmup + measured;

    // Fork Consumer process
    pid_t sub_pid = ::fork();
    if (sub_pid == 0) {
        ::close(pipe_sub_ready[0]);
        ::close(pipe_sub_done[0]);

        IpcClient sub;
        if (!sub.connect_uds(uds, "bench-sub").is_ok() ||
            !sub.subscribe("bench/data").is_ok()) {
            _exit(2);
        }

        std::vector<double> lat_us;
        lat_us.reserve(static_cast<size_t>(measured));
        int rx = 0;
        sub.set_message_callback([&](const std::string&, const uint8_t* data, size_t len) {
            if (len >= sizeof(int64_t)) {
                int64_t sent_ns = 0;
                std::memcpy(&sent_ns, data, sizeof(sent_ns));
                const int64_t now = steady_ns();
                if (rx >= warmup) {
                    lat_us.push_back(static_cast<double>(now - sent_ns) / 1000.0);
                }
                ++rx;
            }
        });

        char rdy = '1';
        ssize_t wn = ::write(pipe_sub_ready[1], &rdy, 1);
        (void)wn;
        ::close(pipe_sub_ready[1]);

        const int64_t deadline = monotonic_ms() + 15000;
        while (rx < total && monotonic_ms() < deadline) {
            sub.poll_once(10);
        }

        const long sub_hwm = read_vmhwm_kib(::getpid());
        std::sort(lat_us.begin(), lat_us.end());
        auto pct = [&](double q) -> double {
            if (lat_us.empty()) return 0.0;
            size_t idx = static_cast<size_t>(q * static_cast<double>(lat_us.size() - 1));
            return lat_us[idx];
        };
        double stats[5] = {
            pct(0.50), pct(0.95), pct(0.99),
            lat_us.empty() ? 0.0 : lat_us.back(),
            static_cast<double>(sub_hwm)
        };
        ssize_t w2 = ::write(pipe_sub_done[1], stats, sizeof(stats));
        (void)w2;
        ::close(pipe_sub_done[1]);
        _exit(rx >= total ? 0 : 3);
    }
    ::close(pipe_sub_ready[1]);
    ::close(pipe_sub_done[1]);

    char rdy = 0;
    ssize_t rn = ::read(pipe_sub_ready[0], &rdy, 1);
    (void)rn;
    ::close(pipe_sub_ready[0]);

    int pipe_pub_done[2]{-1, -1};
    if (::pipe(pipe_pub_done) != 0) _exit(1);

    // Fork Producer process
    pid_t pub_pid = ::fork();
    if (pub_pid == 0) {
        ::close(pipe_pub_done[0]);
        IpcClient pub;
        if (!pub.connect_uds(uds, "bench-pub").is_ok()) _exit(2);

        std::shared_ptr<ShmPool> pool;
        if (mode == "memfd_zerocopy") {
            auto pr = ShmPool::create("bench_pool", 32, payload_bytes, 10000);
            if (!pr.is_ok()) _exit(3);
            pool = std::move(pr.value());
            if (!pub.register_shm_pool(1, pool).is_ok()) _exit(4);
            pub.poll_once(5);
        }

        std::vector<uint8_t> buf(payload_bytes, 0x3C);
        int64_t t_start = 0;

        for (int i = 0; i < total; ++i) {
            if (i == warmup) {
                t_start = steady_ns();
            }
            if (mode == "uds_copy") {
                const int64_t ts = steady_ns();
                std::memcpy(buf.data(), &ts, sizeof(ts));
                pub.publish("bench/data", buf.data(), payload_bytes);
                pub.poll_once(0);
            } else {
                WriteLease wl;
                while (true) {
                    auto r = pool->try_allocate(payload_bytes);
                    if (r.is_ok()) {
                        wl = std::move(r.value());
                        break;
                    }
                    pub.poll_once(0);
                    usleep(50);
                }
                const int64_t ts = steady_ns();
                std::memcpy(wl.data, &ts, sizeof(ts));
                uint32_t slot = wl.slot_idx;
                uint32_t gen = wl.generation;
                pool->commit(wl, payload_bytes, 1, false);
                pub.publish_shm(1, "bench/data", slot, gen, payload_bytes);
                pub.poll_once(0);
            }
        }
        const int64_t t_end = steady_ns();
        const long pub_hwm = read_vmhwm_kib(::getpid());
        double pstats[2] = {
            static_cast<double>(t_end - t_start) / 1000000.0,
            static_cast<double>(pub_hwm)
        };
        ssize_t wp = ::write(pipe_pub_done[1], pstats, sizeof(pstats));
        (void)wp;
        ::close(pipe_pub_done[1]);
        // Keep producer alive briefly until consumer drains
        usleep(100000);
        _exit(0);
    }
    ::close(pipe_pub_done[1]);

    double sub_stats[5]{};
    ssize_t rs = ::read(pipe_sub_done[0], sub_stats, sizeof(sub_stats));
    (void)rs;
    ::close(pipe_sub_done[0]);

    double pub_stats[2]{};
    ssize_t rp = ::read(pipe_pub_done[0], pub_stats, sizeof(pub_stats));
    (void)rp;
    ::close(pipe_pub_done[0]);

    res.broker_peak_rss_kib = read_vmhwm_kib(broker);

    int st = 0;
    ::waitpid(sub_pid, &st, 0);
    ::waitpid(pub_pid, &st, 0);

    ::kill(broker, SIGTERM);
    ::waitpid(broker, &st, 0);
    ::unlink(uds.c_str());

    res.p50_us = sub_stats[0];
    res.p95_us = sub_stats[1];
    res.p99_us = sub_stats[2];
    res.max_us = sub_stats[3];
    res.consumer_peak_rss_kib = static_cast<long>(sub_stats[4]);
    res.elapsed_ms = pub_stats[0];
    res.producer_peak_rss_kib = static_cast<long>(pub_stats[1]);

    const double secs = res.elapsed_ms / 1000.0;
    if (secs > 0.0) {
        const double total_mb = (static_cast<double>(measured) * payload_bytes) / (1024.0 * 1024.0);
        res.throughput_mb_s = total_mb / secs;
        res.msg_per_sec = static_cast<double>(measured) / secs;
    }
    return res;
}

}  // namespace

int main(int argc, char** argv) {
    Logger::instance().set_level(LogLevel::kOff);

    std::string bin_dir = "./build-release";
    std::string json_out;
    bool quick = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--bin-dir" && i + 1 < argc) bin_dir = argv[++i];
        else if (a == "--json-out" && i + 1 < argc) json_out = argv[++i];
        else if (a == "--quick") quick = true;
    }

    const std::string broker_bin = bin_dir + "/edge-ipc-broker";
    struct Spec { uint32_t size; int warmup; int measured; };
    std::vector<Spec> specs = quick
        ? std::vector<Spec>{{4096, 50, 200}, {65536, 50, 200}, {1048576, 10, 50}}
        : std::vector<Spec>{{4096, 100, 1000}, {65536, 100, 1000}, {1048576, 30, 250}};

    std::vector<BenchCaseResult> results;
    for (const auto& s : specs) {
        results.push_back(run_case(broker_bin, "uds_copy", s.size, s.warmup, s.measured));
        results.push_back(run_case(broker_bin, "memfd_zerocopy", s.size, s.warmup, s.measured));
    }

    std::ostringstream json;
    json << "{\n  \"results\": [\n";
    for (size_t i = 0; i < results.size(); ++i) {
        const auto& r = results[i];
        json << "    {"
             << "\"mode\":\"" << r.mode << "\","
             << "\"payload_bytes\":" << r.payload_bytes << ","
             << "\"count\":" << r.count << ","
             << "\"elapsed_ms\":" << r.elapsed_ms << ","
             << "\"throughput_mb_s\":" << r.throughput_mb_s << ","
             << "\"msg_per_sec\":" << r.msg_per_sec << ","
             << "\"p50_us\":" << r.p50_us << ","
             << "\"p95_us\":" << r.p95_us << ","
             << "\"p99_us\":" << r.p99_us << ","
             << "\"max_us\":" << r.max_us << ","
             << "\"broker_peak_rss_kib\":" << r.broker_peak_rss_kib << ","
             << "\"producer_peak_rss_kib\":" << r.producer_peak_rss_kib << ","
             << "\"consumer_peak_rss_kib\":" << r.consumer_peak_rss_kib
             << "}";
        if (i + 1 < results.size()) json << ",";
        json << "\n";
    }
    json << "  ]\n}\n";

    std::cout << json.str();
    if (!json_out.empty()) {
        std::ofstream ofs(json_out);
        ofs << json.str();
    }
    return 0;
}
