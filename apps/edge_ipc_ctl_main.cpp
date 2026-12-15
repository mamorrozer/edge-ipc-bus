#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/logger.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

using namespace edge_ipc;

namespace {

void print_usage(const char* argv0) {
    std::cout << "Usage: " << argv0 << " [--uds <path> | --tcp <host:port>] <command> [--json]\n"
              << "Commands: stats, topics, peers, metrics, ping\n";
}

bool parse_host_port(const std::string& s, std::string& host, uint16_t& port) {
    auto pos = s.rfind(':');
    if (pos == std::string::npos) return false;
    host = s.substr(0, pos);
    int p = std::atoi(s.substr(pos + 1).c_str());
    if (p <= 0 || p > 65535) return false;
    port = static_cast<uint16_t>(p);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    Logger::instance().set_level(LogLevel::kWarn);
    std::string uds_path = "/tmp/edge-ipc-bus.sock";
    std::string tcp_host;
    uint16_t tcp_port = 0;
    bool use_tcp = false;
    std::string cmd;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--uds" && i + 1 < argc) {
            uds_path = argv[++i];
            use_tcp = false;
        } else if (arg == "--tcp" && i + 1 < argc) {
            if (!parse_host_port(argv[++i], tcp_host, tcp_port)) {
                std::cerr << "Invalid --tcp host:port\n";
                return 2;
            }
            use_tcp = true;
        } else if (arg == "--json") {
            // stats already emits JSON
        } else if (cmd.empty()) {
            cmd = arg;
        }
    }

    if (cmd.empty()) {
        print_usage(argv[0]);
        return 2;
    }

    IpcClient client;
    Status st = use_tcp ? client.connect_tcp(tcp_host, tcp_port, "edge-ipc-ctl")
                        : client.connect_uds(uds_path, "edge-ipc-ctl");
    if (!st.is_ok()) {
        std::cerr << "Connect failed: " << st.to_string() << "\n";
        return 1;
    }

    auto res = client.admin_query(cmd, 2000);
    if (!res.is_ok()) {
        std::cerr << "Command failed: " << res.status().to_string() << "\n";
        return 1;
    }

    std::cout << res.value() << "\n";
    return 0;
}
