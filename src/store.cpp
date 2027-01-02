#include "store.h"

#include <algorithm>
#include <chrono>

namespace kv {

Millis now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

Store::Store(Millis (*clock)()) : clock_(clock) {}

bool Store::expired(const Entry& e) const { return !loading_ && e.expire_at != 0 && past(e.expire_at); }

void Store::track(Entry& e) {
    if (e.volatile_slot != SIZE_MAX) return;
    e.volatile_slot = volatile_.size();
    volatile_.push_back(&e);
}

void Store::untrack(Entry& e) {
    if (e.volatile_slot == SIZE_MAX) return;
    // Move the last entry into this slot and tell it where it went.
    volatile_[e.volatile_slot] = volatile_.back();
    volatile_[e.volatile_slot]->volatile_slot = e.volatile_slot;
    volatile_.pop_back();
    e.volatile_slot = SIZE_MAX;
}

void Store::remove(Entry* e) {
    untrack(*e);
    dict_.erase(e);
}

Entry* Store::find_live(const std::string& key) {
    Entry* e = dict_.find(key);
    if (e && expired(*e)) {
        remove(e);
        return nullptr;
    }
    return e;
}

std::optional<std::string> Store::get(const std::string& key) {
    Entry* e = find_live(key);
    if (!e) return std::nullopt;
    return e->value;
}

const std::string* Store::find(const std::string& key) {
    Entry* e = find_live(key);
    return e ? &e->value : nullptr;
}

std::string* Store::find_mutable(const std::string& key) {
    Entry* e = find_live(key);
    return e ? &e->value : nullptr;
}

void Store::set(const std::string& key, std::string value, std::optional<Millis> expire_at) {
    Entry& e = *dict_.find_or_insert(key);
    e.value = std::move(value);
    if (expire_at) {
        e.expire_at = *expire_at;
        track(e);
    } else {
        // A plain SET removes any previous deadline, as in Redis.
        e.expire_at = 0;
        untrack(e);
    }
}

bool Store::del(const std::string& key) {
    Entry* e = find_live(key);
    if (!e) return false;
    remove(e);
    return true;
}

bool Store::exists(const std::string& key) { return find_live(key) != nullptr; }

size_t Store::size() {
    // Exact count: sweep every key with a deadline (O(volatile keys)), unlike the sampled cycle.
    Millis now = clock_();
    for (size_t i = 0; i < volatile_.size();) {
        if (volatile_[i]->expire_at <= now) remove(volatile_[i]);  // moves the last one into slot i, so don't advance
        else ++i;
    }
    return dict_.size();
}

void Store::clear() {
    dict_.clear();
    volatile_.clear();
}

bool Store::expire_at(const std::string& key, Millis when) {
    Entry* e = find_live(key);
    if (!e) return false;
    if (!loading_ && past(when)) {  // a deadline in the past deletes the key now
        remove(e);
        return true;
    }
    e->expire_at = std::max<Millis>(when, 1);  // 0 means "never", so the epoch itself becomes 1
    track(*e);
    return true;
}

bool Store::persist(const std::string& key) {
    Entry* e = find_live(key);
    if (!e || e->expire_at == 0) return false;
    e->expire_at = 0;
    untrack(*e);
    return true;
}

int64_t Store::ttl_ms(const std::string& key) {
    Entry* e = find_live(key);
    if (!e) return -2;
    if (e->expire_at == 0) return -1;
    return std::max<int64_t>(e->expire_at - clock_(), 0);  // the clock may tick past it: -1/-2 mean other things
}

std::optional<Millis> Store::deadline(const std::string& key) {
    Entry* e = find_live(key);
    if (!e || e->expire_at == 0) return std::nullopt;
    return e->expire_at;
}

std::vector<std::string> Store::keys(const std::string& pattern) {
    std::vector<std::string> out;
    Millis now = clock_();
    dict_.for_each([&](const Entry& e) {
        if (e.expire_at != 0 && e.expire_at <= now) return;
        if (glob_match(pattern, e.key)) out.push_back(e.key);
    });
    return out;
}

size_t Store::expire_cycle(size_t sample, int max_rounds) {
    size_t deleted_total = 0;
    for (int round = 0; round < max_rounds && !volatile_.empty(); ++round) {
        size_t n = std::min(sample, volatile_.size());
        size_t deleted = 0;
        Millis now = clock_();
        for (size_t i = 0; i < n && !volatile_.empty(); ++i) {
            Entry* e = volatile_[std::uniform_int_distribution<size_t>(0, volatile_.size() - 1)(rng_)];
            if (e->expire_at <= now) {
                remove(e);
                ++deleted;
            }
        }
        deleted_total += deleted;
        if (deleted * 4 <= n) break;  // 25% or fewer expired: memory is under control
    }
    return deleted_total;
}

bool glob_match(std::string_view p, std::string_view s) {
    size_t pi = 0, si = 0, star_p = std::string_view::npos, star_s = 0;
    while (si < s.size()) {
        if (pi < p.size() && p[pi] == '*') {
            star_p = pi++;
            star_s = si;
            continue;
        }
        if (pi < p.size()) {
            bool match = false;
            size_t next = pi + 1;
            if (p[pi] == '?') {
                match = true;
            } else if (p[pi] == '[') {
                size_t j = pi + 1;
                bool negate = j < p.size() && p[j] == '^';
                if (negate) ++j;
                bool in = false;
                while (j < p.size() && p[j] != ']') {
                    if (p[j] == '\\' && j + 1 < p.size()) {
                        in |= p[j + 1] == s[si];
                        j += 2;
                    } else if (j + 2 < p.size() && p[j + 1] == '-' && p[j + 2] != ']') {
                        in |= p[j] <= s[si] && s[si] <= p[j + 2];
                        j += 3;
                    } else {
                        in |= p[j] == s[si];
                        ++j;
                    }
                }
                match = negate ? !in : in;
                next = j < p.size() ? j + 1 : j;
            } else if (p[pi] == '\\' && pi + 1 < p.size()) {
                match = p[pi + 1] == s[si];
                next = pi + 2;
            } else {
                match = p[pi] == s[si];
            }
            if (match) {
                pi = next;
                ++si;
                continue;
            }
        }
        if (star_p == std::string_view::npos) return false;
        pi = star_p + 1;  // backtrack: let the last * absorb one more character
        si = ++star_s;
    }
    while (pi < p.size() && p[pi] == '*') ++pi;
    return pi == p.size();
}

}  // namespace kv
