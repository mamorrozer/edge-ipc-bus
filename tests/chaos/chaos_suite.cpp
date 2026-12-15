#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

using namespace edge_ipc;

namespace {

pid_t spawn_proc(const std::string& exe, const std::vector<std::string>& args) {
    pid_t pid = ::fork();
    if (pid == 0) {
        std::vector<char*> argv;
        argv.push_back(const_cast<char*>(exe.c_str()));
        for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
        argv.push_back(nullptr);
        ::execv(exe.c_str(), argv.data());
        _exit(127);
    }
    return pid;
}

bool wait_for_broker(const std::string& uds_path, int timeout_ms = 3000) {
    const int64_t deadline = monotonic_ms() + timeout_ms;
    while (monotonic_ms() < deadline) {
        IpcClient c;
        if (c.connect_uds(uds_path, "probe").is_ok()) {
            auto r = c.admin_query("ping", 500);
            if (r.is_ok() && r.value() == "pong") return true;
        }
        usleep(15000);
    }
    return false;
}

long extract_json_num(const std::string& json, const std::string& key) {
    std::string needle = "\"" + key + "\":";
    auto pos = json.find(needle);
    if (pos == std::string::npos) return -1;
    pos += needle.size();
    return std::atol(json.c_str() + pos);
}

int wait_pid_exit(pid_t pid, int timeout_ms = 5000) {
    const int64_t deadline = monotonic_ms() + timeout_ms;
    int status = 0;
    while (monotonic_ms() < deadline) {
        pid_t r = ::waitpid(pid, &status, WNOHANG);
        if (r == pid) {
            return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
        }
        usleep(10000);
    }
    ::kill(pid, SIGKILL);
    ::waitpid(pid, &status, 0);
    return -2;
}

}  // namespace

int main(int argc, char** argv) {
    Logger::instance().set_level(LogLevel::kOff);

    std::string bin_dir = "./build-release";
    std::string json_out;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--bin-dir" && i + 1 < argc) bin_dir = argv[++i];
        else if (a == "--json-out" && i + 1 < argc) json_out = argv[++i];
    }

    const std::string broker_bin = bin_dir + "/edge-ipc-broker";
    const std::string worker_bin = bin_dir + "/chaos_worker";
    const int self_pid = static_cast<int>(::getpid());

    bool case1_ok = false;
    bool case2_ok = false;
    bool case3_ok = false;
    bool case4_ok = false;

    long c2_dropped = 0;
    long c2_rss_bytes = 0;
    long c3_baseline_fds = 0;
    long c3_final_fds = 0;
    long c3_reclaimed = 0;
    double c4_shutdown_ms = -1.0;

    // ---- Case 1: Concurrent Multi-Process Storm (8 workers: UDS + TCP + RPC) ----
    {
        const std::string uds = "/tmp/edge_chaos_c1_" + std::to_string(self_pid) + ".sock";
        const std::string tcp_port = std::to_string(21000 + (self_pid % 1000));
        pid_t broker = spawn_proc(broker_bin, {"--uds", uds, "--tcp", "127.0.0.1:" + tcp_port, "--log-level", "off"});
        if (broker > 0 && wait_for_broker(uds)) {
            std::vector<pid_t> pids;
            pids.push_back(spawn_proc(worker_bin, {"rpc_srv", "--uds", uds, "--method", "storm.echo", "--hold-ms", "2000"}));
            pids.push_back(spawn_proc(worker_bin, {"sub_copy", "--tcp", "127.0.0.1:" + tcp_port, "--topic", "storm/a", "--expect", "50", "--timeout-ms", "4000"}));
            pids.push_back(spawn_proc(worker_bin, {"sub_copy", "--uds", uds, "--topic", "storm/b", "--expect", "50", "--timeout-ms", "4000"}));
            usleep(120000);
            pids.push_back(spawn_proc(worker_bin, {"pub_copy", "--uds", uds, "--topic", "storm/a", "--size", "512", "--count", "50"}));
            pids.push_back(spawn_proc(worker_bin, {"pub_copy", "--tcp", "127.0.0.1:" + tcp_port, "--topic", "storm/b", "--size", "512", "--count", "50"}));
            pids.push_back(spawn_proc(worker_bin, {"rpc_cli", "--uds", uds, "--method", "storm.echo", "--count", "30"}));
            pids.push_back(spawn_proc(worker_bin, {"rpc_cli", "--tcp", "127.0.0.1:" + tcp_port, "--method", "storm.echo", "--count", "30"}));
            pids.push_back(spawn_proc(worker_bin, {"rpc_cli", "--uds", uds, "--method", "storm.echo", "--count", "30"}));

            bool all_ok = true;
            for (pid_t p : pids) {
                if (wait_pid_exit(p, 6000) != 0) all_ok = false;
            }
            IpcClient ping;
            if (all_ok && ping.connect_uds(uds, "c1-verify").is_ok()) {
                auto r = ping.admin_query("ping", 1000);
                case1_ok = r.is_ok() && r.value() == "pong";
            }
        }
        if (broker > 0) {
            ::kill(broker, SIGTERM);
            wait_pid_exit(broker, 2000);
        }
        ::unlink(uds.c_str());
    }

    // ---- Case 2: Slow Consumer Backpressure (bounded RSS + drop_oldest + healthy sub) ----
    {
        const std::string uds = "/tmp/edge_chaos_c2_" + std::to_string(self_pid) + ".sock";
        pid_t broker = spawn_proc(broker_bin, {
            "--uds", uds,
            "--high-watermark", "32768",
            "--max-outbound", "262144",
            "--slow-policy", "drop_oldest",
            "--log-level", "off"
        });
        if (broker > 0 && wait_for_broker(uds)) {
            pid_t stalled = spawn_proc(worker_bin, {"sub_stalled", "--uds", uds, "--topic", "bp/frame", "--hold-ms", "1500"});
            pid_t healthy = spawn_proc(worker_bin, {"sub_copy", "--uds", uds, "--topic", "bp/frame", "--expect", "80", "--timeout-ms", "4000"});
            usleep(120000);
            pid_t pub = spawn_proc(worker_bin, {"pub_copy", "--uds", uds, "--topic", "bp/frame", "--size", "65536", "--count", "80", "--interval-us", "1000"});

            bool pub_ok = (wait_pid_exit(pub, 5000) == 0);
            bool healthy_ok = (wait_pid_exit(healthy, 5000) == 0);
            wait_pid_exit(stalled, 3000);

            IpcClient ctl;
            if (pub_ok && healthy_ok && ctl.connect_uds(uds, "c2-ctl").is_ok()) {
                auto st = ctl.admin_query("stats", 1000);
                if (st.is_ok()) {
                    c2_dropped = extract_json_num(st.value(), "messages_dropped_total");
                    c2_rss_bytes = extract_json_num(st.value(), "rss_bytes");
                    case2_ok = (c2_dropped > 0) && (c2_rss_bytes > 0) && (c2_rss_bytes < 64L * 1024L * 1024L);
                }
            }
        }
        if (broker > 0) {
            ::kill(broker, SIGTERM);
            wait_pid_exit(broker, 2000);
        }
        ::unlink(uds.c_str());
    }

    // ---- Case 3: SIGKILL SHM Orphan Reclamation & Zero FD Leak ----
    {
        const std::string uds = "/tmp/edge_chaos_c3_" + std::to_string(self_pid) + ".sock";
        pid_t broker = spawn_proc(broker_bin, {"--uds", uds, "--orphan-scan-ms", "40", "--log-level", "off"});
        if (broker > 0 && wait_for_broker(uds)) {
            {
                IpcClient ctl;
                if (ctl.connect_uds(uds, "c3-base").is_ok()) {
                    auto st = ctl.admin_query("stats", 1000);
                    if (st.is_ok()) c3_baseline_fds = extract_json_num(st.value(), "open_fds");
                }
            }

            // 3 waves x 4 processes (12 SIGKILLs)
            for (int wave = 0; wave < 3; ++wave) {
                std::vector<pid_t> k_pids;
                k_pids.push_back(spawn_proc(worker_bin, {"shm_sub", "--uds", uds, "--topic", "chaos/shm", "--expect", "999", "--timeout-ms", "3000"}));
                k_pids.push_back(spawn_proc(worker_bin, {"shm_sub", "--uds", uds, "--topic", "chaos/shm", "--expect", "999", "--timeout-ms", "3000"}));
                k_pids.push_back(spawn_proc(worker_bin, {"shm_prod_hold", "--uds", uds, "--topic", "chaos/shm", "--hold-ms", "3000"}));
                k_pids.push_back(spawn_proc(worker_bin, {"shm_prod_hold", "--uds", uds, "--topic", "chaos/shm", "--hold-ms", "3000"}));
                usleep(120000);
                for (pid_t kp : k_pids) {
                    ::kill(kp, SIGKILL);
                }
                for (pid_t kp : k_pids) {
                    int s = 0;
                    ::waitpid(kp, &s, 0);
                }
            }

            // Allow orphan timer & peer close cleanup to settle
            usleep(150000);

            // Post-chaos clean SHM wave must succeed 100%
            pid_t clean_sub = spawn_proc(worker_bin, {"shm_sub", "--uds", uds, "--topic", "chaos/clean", "--expect", "20", "--timeout-ms", "4000"});
            usleep(100000);
            pid_t clean_prod = spawn_proc(worker_bin, {"shm_prod_clean", "--uds", uds, "--topic", "chaos/clean", "--count", "20"});
            bool clean_ok = (wait_pid_exit(clean_prod, 5000) == 0) && (wait_pid_exit(clean_sub, 5000) == 0);

            usleep(50000);
            IpcClient ctl;
            if (clean_ok && ctl.connect_uds(uds, "c3-final").is_ok()) {
                auto st = ctl.admin_query("stats", 1000);
                if (st.is_ok()) {
                    c3_final_fds = extract_json_num(st.value(), "open_fds");
                    c3_reclaimed = extract_json_num(st.value(), "shm_orphans_reclaimed_total");
                    const long fd_diff = std::labs(c3_final_fds - c3_baseline_fds);
                    case3_ok = (c3_reclaimed > 0) && (fd_diff <= 2);
                }
            }
        }
        if (broker > 0) {
            ::kill(broker, SIGTERM);
            wait_pid_exit(broker, 2000);
        }
        ::unlink(uds.c_str());
    }

    // ---- Case 4: SIGTERM Graceful Shutdown Latency Gate (< 200ms) ----
    {
        const std::string uds = "/tmp/edge_chaos_c4_" + std::to_string(self_pid) + ".sock";
        pid_t broker = spawn_proc(broker_bin, {"--uds", uds, "--log-level", "off"});
        if (broker > 0 && wait_for_broker(uds)) {
            IpcClient c1, c2;
            c1.connect_uds(uds, "c4-a");
            c2.connect_uds(uds, "c4-b");

            const int64_t t0 = steady_ns();
            ::kill(broker, SIGTERM);
            int code = wait_pid_exit(broker, 2000);
            c4_shutdown_ms = static_cast<double>(steady_ns() - t0) / 1000000.0;

            struct stat st {};
            bool sock_gone = (::stat(uds.c_str(), &st) != 0);
            case4_ok = (code == 0) && sock_gone && (c4_shutdown_ms < 200.0);
        } else if (broker > 0) {
            ::kill(broker, SIGKILL);
            wait_pid_exit(broker, 1000);
        }
        ::unlink(uds.c_str());
    }

    const bool all_passed = case1_ok && case2_ok && case3_ok && case4_ok;

    std::ostringstream json;
    json << "{\n"
         << "  \"all_passed\": " << (all_passed ? "true" : "false") << ",\n"
         << "  \"cases\": {\n"
         << "    \"concurrent_storm\": {\"passed\": " << (case1_ok ? "true" : "false") << ", \"workers\": 8},\n"
         << "    \"slow_consumer_backpressure\": {\"passed\": " << (case2_ok ? "true" : "false")
         << ", \"messages_dropped_total\": " << c2_dropped << ", \"broker_rss_bytes\": " << c2_rss_bytes << "},\n"
         << "    \"sigkill_shm_orphan_and_fd_leak\": {\"passed\": " << (case3_ok ? "true" : "false")
         << ", \"baseline_open_fds\": " << c3_baseline_fds << ", \"final_open_fds\": " << c3_final_fds
         << ", \"shm_orphans_reclaimed_total\": " << c3_reclaimed << "},\n"
         << "    \"sigterm_graceful_shutdown\": {\"passed\": " << (case4_ok ? "true" : "false")
         << ", \"shutdown_ms\": " << c4_shutdown_ms << "}\n"
         << "  }\n"
         << "}\n";

    std::cout << json.str();
    if (!json_out.empty()) {
        std::ofstream ofs(json_out);
        ofs << json.str();
    }

    return all_passed ? 0 : 1;
}
