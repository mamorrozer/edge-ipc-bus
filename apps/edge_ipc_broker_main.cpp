#include "edge_ipc/broker/broker.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/reactor/event_loop.hpp"

#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

using namespace edge_ipc;

namespace {

void print_usage(const char* argv0) {
    std::cout << "Usage: " << argv0 << " [options]\n"
              << "  --uds <path>            UDS socket path (default: /tmp/edge-ipc-bus.sock)\n"
              << "  --no-uds                Disable UDS listener\n"
              << "  --tcp <host:port>       Enable TCP listener (e.g. 127.0.0.1:19870)\n"
              << "  --metrics-port <port>   Enable HTTP /metrics & /healthz on port\n"
              << "  --high-watermark <B>    Write high watermark bytes (default: 1048576)\n"
              << "  --max-outbound <B>      Max outbound bytes per peer (default: 8388608)\n"
              << "  --slow-policy <mode>    drop_oldest | disconnect (default: drop_oldest)\n"
              << "  --heartbeat-ms <ms>     Heartbeat timeout ms, 0=off (default: 5000)\n"
              << "  --orphan-scan-ms <ms>   SHM orphan scan interval ms (default: 250)\n"
              << "  --log-level <lvl>       trace|debug|info|warn|error|off\n";
}

bool parse_host_port(const std::string& s, std::string& host, uint16_t& port) {
    auto pos = s.rfind(':');
    if (pos == std::string::npos) return false;
    host = s.substr(0, pos);
    int p = std::atoi(s.substr(pos + 1).c_str());
    if (p < 0 || p > 65535) return false;
    port = static_cast<uint16_t>(p);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    BrokerOptions opts;
    opts.uds_path = "/tmp/edge-ipc-bus.sock";

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--no-uds") {
            opts.uds_path.clear();
        } else if (arg == "--uds" && i + 1 < argc) {
            opts.uds_path = argv[++i];
        } else if (arg == "--tcp" && i + 1 < argc) {
            opts.enable_tcp = true;
            if (!parse_host_port(argv[++i], opts.tcp_host, opts.tcp_port)) {
                std::cerr << "Invalid --tcp host:port\n";
                return 2;
            }
        } else if (arg == "--metrics-port" && i + 1 < argc) {
            opts.enable_metrics_http = true;
            opts.metrics_port = static_cast<uint16_t>(std::atoi(argv[++i]));
        } else if (arg == "--high-watermark" && i + 1 < argc) {
            opts.write_high_watermark = static_cast<size_t>(std::stoull(argv[++i]));
        } else if (arg == "--max-outbound" && i + 1 < argc) {
            opts.max_outbound_bytes = static_cast<size_t>(std::stoull(argv[++i]));
        } else if (arg == "--slow-policy" && i + 1 < argc) {
            std::string mode = argv[++i];
            if (mode == "disconnect") {
                opts.slow_policy = SlowConsumerPolicy::kDisconnect;
            } else if (mode == "drop_oldest") {
                opts.slow_policy = SlowConsumerPolicy::kDropOldest;
            } else {
                std::cerr << "Unknown --slow-policy: " << mode << "\n";
                return 2;
            }
        } else if (arg == "--heartbeat-ms" && i + 1 < argc) {
            opts.heartbeat_timeout_ms = std::stoll(argv[++i]);
        } else if (arg == "--orphan-scan-ms" && i + 1 < argc) {
            opts.orphan_scan_ms = std::stoll(argv[++i]);
        } else if (arg == "--log-level" && i + 1 < argc) {
            Logger::instance().set_level(parse_log_level(argv[++i]));
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            print_usage(argv[0]);
            return 2;
        }
    }

    EventLoop loop;
    if (!loop.enable_signal_shutdown().is_ok()) {
        std::cerr << "Failed to initialize signalfd\n";
        return 1;
    }

    Broker broker(&loop, opts);
    Status st = broker.start();
    if (!st.is_ok()) {
        std::cerr << "Broker failed to start: " << st.to_string() << "\n";
        return 1;
    }

    EDGE_LOG_INFO("edge-ipc-broker started (uds=%s tcp=%s:%u metrics_port=%u)",
                  opts.uds_path.empty() ? "disabled" : opts.uds_path.c_str(),
                  opts.enable_tcp ? opts.tcp_host.c_str() : "disabled",
                  broker.tcp_port(),
                  broker.metrics_port());

    loop.run();
    broker.stop();
    EDGE_LOG_INFO("edge-ipc-broker exited cleanly");
    return 0;
}
