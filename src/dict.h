// The hash table behind the keyspace: separate chaining with *incremental* resizing.
//
// A hash table gets slower as it fills, so it must move to a bigger array now and then.
// std::unordered_map moves everything at once, which froze the server for about a third of a
// second at a few million keys, because one thread serves everyone. Here the old and new arrays
// live side by side and every insert or delete moves a few buckets across, so no single command
// pays for the whole move. Redis's dict.c works the same way.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>

namespace kv {

struct Entry {
    Entry* next = nullptr;  // next entry in the same bucket
    uint64_t hash = 0;      // kept so that resizing doesn't hash every key again
    std::string key;
    std::string value;
    int64_t expire_at = 0;            // milliseconds since the Unix epoch; 0 = never
    size_t volatile_slot = SIZE_MAX;  // position in Store::volatile_ if it has a deadline
};

// SipHash-1-3: a keyed hash. With an unkeyed one, an attacker can work out many keys that share
// a bucket and turn every lookup into a walk down one long list ("hash flooding").
uint64_t siphash13(std::string_view data, uint64_t k0, uint64_t k1);

class Dict {
public:
    Dict();
    ~Dict() { clear(); }
    Dict(const Dict&) = delete;
    Dict& operator=(const Dict&) = delete;

    Entry* find(std::string_view key) const;
    // The entry for `key`, created empty if missing. Entries never move in memory, so the
    // pointer stays valid until that entry is erased, whatever else changes.
    Entry* find_or_insert(std::string_view key);
    void erase(Entry* e);
    void clear();

    size_t size() const { return size_; }
    bool resizing() const { return old_.buckets != nullptr; }
    // Move up to `buckets` buckets from the old array to the new one (no-op when not resizing).
    void resize_step(size_t buckets);

    template <typename F>
    void for_each(F&& fn) const {
        for (const Table* t : {&old_, &table_})
            for (size_t i = 0; i < t->count; ++i)
                for (const Entry* e = t->buckets.get()[i]; e; e = e->next) fn(*e);
    }

private:
    struct Free {
        void operator()(Entry** p) const { std::free(p); }
    };
    struct Table {
        std::unique_ptr<Entry*[], Free> buckets;
        size_t count = 0;  // always a power of two, so `hash & (count - 1)` picks the bucket
        Entry** slot(uint64_t hash) const { return &buckets.get()[hash & (count - 1)]; }
    };
    static Table make_table(size_t count);
    Entry* find(std::string_view key, uint64_t hash) const;

    Table table_;  // where new entries go
    Table old_;    // being emptied into table_; no buckets when not resizing
    size_t next_bucket_ = 0;  // old_ buckets before this one are already empty
    size_t size_ = 0;
    uint64_t k0_, k1_;  // random per process
};

}  // namespace kv
