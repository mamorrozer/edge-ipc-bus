#include "edge_ipc/common/logger.hpp"

#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <mutex>
#include <unistd.h>

namespace edge_ipc {
namespace {

std::mutex& log_mutex() {
    static std::mutex mtx;
    return mtx;
}

const char* level_str(LogLevel lvl) noexcept {
    switch (lvl) {
        case LogLevel::kTrace: return "TRACE";
        case LogLevel::kDebug: return "DEBUG";
        case LogLevel::kInfo: return "INFO";
        case LogLevel::kWarn: return "WARN";
        case LogLevel::kError: return "ERROR";
        case LogLevel::kOff: return "OFF";
    }
    return "UNK";
}

const char* base_name(const char* path) noexcept {
    if (!path) return "";
    const char* slash = std::strrchr(path, '/');
    return slash ? (slash + 1) : path;
}

}  // namespace

Logger& Logger::instance() noexcept {
    static Logger inst;
    return inst;
}

void Logger::log(LogLevel lvl, const char* file, int line, const char* fmt, ...) {
    if (!enabled(lvl)) return;

    struct timespec ts {};
    ::clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm_now {};
    ::localtime_r(&ts.tv_sec, &tm_now);

    char msg_buf[1024];
    va_list args;
    va_start(args, fmt);
    std::vsnprintf(msg_buf, sizeof(msg_buf), fmt, args);
    va_end(args);

    std::lock_guard<std::mutex> lock(log_mutex());
    std::fprintf(stderr, "%02d:%02d:%02d.%03ld [%s] [pid=%d] %s:%d: %s\n",
                 tm_now.tm_hour, tm_now.tm_min, tm_now.tm_sec,
                 ts.tv_nsec / 1000000L, level_str(lvl),
                 static_cast<int>(::getpid()), base_name(file), line, msg_buf);
}

LogLevel parse_log_level(const std::string& s) noexcept {
    if (s == "trace" || s == "TRACE") return LogLevel::kTrace;
    if (s == "debug" || s == "DEBUG") return LogLevel::kDebug;
    if (s == "info" || s == "INFO") return LogLevel::kInfo;
    if (s == "warn" || s == "WARN") return LogLevel::kWarn;
    if (s == "error" || s == "ERROR") return LogLevel::kError;
    if (s == "off" || s == "OFF") return LogLevel::kOff;
    return LogLevel::kInfo;
}

}  // namespace edge_ipc
