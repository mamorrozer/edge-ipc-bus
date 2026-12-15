#include "edge_ipc/broker/topic_router.hpp"

#include <algorithm>

namespace edge_ipc {
namespace {

std::vector<std::string> split_segments(const std::string& s) {
    std::vector<std::string> segs;
    size_t start = 0;
    while (start <= s.size()) {
        size_t pos = s.find('/', start);
        if (pos == std::string::npos) {
            segs.push_back(s.substr(start));
            break;
        }
        segs.push_back(s.substr(start, pos - start));
        start = pos + 1;
    }
    return segs;
}

}  // namespace

bool TopicRouter::match(const std::string& pattern, const std::string& topic) {
    if (pattern == topic || pattern == "#") {
        return true;
    }
    const auto p = split_segments(pattern);
    const auto t = split_segments(topic);

    // Trailing "/*" acts as multi-level suffix match (e.g. "sensor/*" matches "sensor/a/b")
    // while "*" alone matches any single or multi-level topic.
    if (pattern == "*") {
        return true;
    }

    size_t i = 0;
    for (; i < p.size(); ++i) {
        if (p[i] == "#") {
            return true;
        }
        if (p[i] == "*" && i + 1 == p.size()) {
            return i < t.size();
        }
        if (i >= t.size()) {
            return false;
        }
        if (p[i] == "+" || p[i] == "*") {
            continue;
        }
        if (p[i] != t[i]) {
            return false;
        }
    }
    return i == t.size();
}

void TopicRouter::subscribe(uint64_t peer_id, const std::string& pattern) {
    if (pattern.empty()) return;
    pattern_subs_[pattern].insert(peer_id);
    peer_patterns_[peer_id].insert(pattern);
}

void TopicRouter::unsubscribe(uint64_t peer_id, const std::string& pattern) {
    auto it = pattern_subs_.find(pattern);
    if (it != pattern_subs_.end()) {
        it->second.erase(peer_id);
        if (it->second.empty()) {
            pattern_subs_.erase(it);
        }
    }
    auto pit = peer_patterns_.find(peer_id);
    if (pit != peer_patterns_.end()) {
        pit->second.erase(pattern);
        if (pit->second.empty()) {
            peer_patterns_.erase(pit);
        }
    }
}

void TopicRouter::remove_peer(uint64_t peer_id) {
    auto pit = peer_patterns_.find(peer_id);
    if (pit == peer_patterns_.end()) {
        return;
    }
    for (const auto& pat : pit->second) {
        auto it = pattern_subs_.find(pat);
        if (it != pattern_subs_.end()) {
            it->second.erase(peer_id);
            if (it->second.empty()) {
                pattern_subs_.erase(it);
            }
        }
    }
    peer_patterns_.erase(pit);
}

std::vector<uint64_t> TopicRouter::match_subscribers(const std::string& topic) {
    topic_published_[topic] += 1;
    std::unordered_set<uint64_t> unique_peers;
    for (const auto& kv : pattern_subs_) {
        if (match(kv.first, topic)) {
            unique_peers.insert(kv.second.begin(), kv.second.end());
        }
    }
    std::vector<uint64_t> out(unique_peers.begin(), unique_peers.end());
    std::sort(out.begin(), out.end());
    return out;
}

void TopicRouter::record_drop(const std::string& topic, uint64_t count) {
    topic_dropped_[topic] += count;
}

std::unordered_map<std::string, TopicStats> TopicRouter::snapshot() const {
    std::unordered_map<std::string, TopicStats> out;
    for (const auto& kv : pattern_subs_) {
        out[kv.first].subscriber_count = kv.second.size();
    }
    for (const auto& kv : topic_published_) {
        out[kv.first].messages_published = kv.second;
    }
    for (const auto& kv : topic_dropped_) {
        out[kv.first].messages_dropped = kv.second;
    }
    return out;
}

}  // namespace edge_ipc
