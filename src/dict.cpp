#include "dict.h"

#include <cstdlib>
#include <cstring>
#include <new>
#include <random>

namespace kv {

namespace {

constexpr size_t kInitialBuckets = 16;
constexpr size_t kBucketsPerWrite = 4;  // the move finishes long before the new array fills up

uint64_t rotl(uint64_t x, int b) { return (x << b) | (x >> (64 - b)); }

}  // namespace

uint64_t siphash13(std::string_view data, uint64_t k0, uint64_t k1) {
    uint64_t v0 = k0 ^ 0x736f6d6570736575ULL, v1 = k1 ^ 0x646f72616e646f6dULL;
    uint64_t v2 = k0 ^ 0x6c7967656e657261ULL, v3 = k1 ^ 0x7465646279746573ULL;
    auto round = [&] {
        v0 += v1; v1 = rotl(v1, 13); v1 ^= v0; v0 = rotl(v0, 32);
        v2 += v3; v3 = rotl(v3, 16); v3 ^= v2;
        v0 += v3; v3 = rotl(v3, 21); v3 ^= v0;
        v2 += v1; v1 = rotl(v1, 17); v1 ^= v2; v2 = rotl(v2, 32);
    };
    size_t i = 0;
    for (; i + 8 <= data.size(); i += 8) {
        uint64_t word;
        std::memcpy(&word, data.data() + i, 8);
        v3 ^= word;
        round();
        v0 ^= word;
    }
    uint64_t last = static_cast<uint64_t>(data.size()) << 56;
    for (size_t j = 0; i + j < data.size(); ++j)
        last |= static_cast<uint64_t>(static_cast<unsigned char>(data[i + j])) << (8 * j);
    v3 ^= last;
    round();
    v0 ^= last;
    v2 ^= 0xff;
    round();
    round();
    round();
    return v0 ^ v1 ^ v2 ^ v3;
}

Dict::Dict() : table_(make_table(kInitialBuckets)) {
    std::random_device rd;
    k0_ = (uint64_t{rd()} << 32) | rd();
    k1_ = (uint64_t{rd()} << 32) | rd();
}

Dict::Table Dict::make_table(size_t count) {
    // calloc, not new[]: for a big array the system hands out pages that are already zero and
    // only backs them when touched, so even a huge array appears without a pause.
    auto* p = static_cast<Entry**>(std::calloc(count, sizeof(Entry*)));
    if (!p) throw std::bad_alloc();
    Table t;
    t.buckets.reset(p);
    t.count = count;
    return t;
}

Entry* Dict::find(std::string_view key) const { return find(key, siphash13(key, k0_, k1_)); }

Entry* Dict::find(std::string_view key, uint64_t hash) const {
    for (Entry* e = *table_.slot(hash); e; e = e->next)
        if (e->hash == hash && e->key == key) return e;
    if (resizing())
        for (Entry* e = *old_.slot(hash); e; e = e->next)
            if (e->hash == hash && e->key == key) return e;
    return nullptr;
}

Entry* Dict::find_or_insert(std::string_view key) {
    uint64_t hash = siphash13(key, k0_, k1_);
    if (Entry* e = find(key, hash)) return e;
    resize_step(kBucketsPerWrite);
    if (size_ >= table_.count && !resizing()) {  // one entry per bucket on average: double it
        Table bigger = make_table(table_.count * 2);
        old_ = std::move(table_);
        table_ = std::move(bigger);
        next_bucket_ = 0;
    }
    auto* e = new Entry;
    e->hash = hash;
    e->key.assign(key);
    Entry** slot = table_.slot(hash);
    e->next = *slot;
    *slot = e;
    ++size_;
    return e;
}

void Dict::erase(Entry* e) {
    for (Table* t : {&table_, &old_}) {
        if (!t->buckets) continue;
        for (Entry** link = t->slot(e->hash); *link; link = &(*link)->next) {
            if (*link != e) continue;
            *link = e->next;  // unlink by pointing the previous link past it
            delete e;
            --size_;
            resize_step(kBucketsPerWrite);
            return;
        }
    }
}

void Dict::resize_step(size_t buckets) {
    for (; buckets > 0 && resizing(); --buckets) {
        Entry*& head = old_.buckets.get()[next_bucket_];
        while (Entry* e = head) {
            head = e->next;
            Entry** slot = table_.slot(e->hash);
            e->next = *slot;
            *slot = e;
        }
        if (++next_bucket_ == old_.count) old_ = Table{};
    }
}

void Dict::clear() {
    for (Table* t : {&old_, &table_})
        for (size_t i = 0; i < t->count; ++i)
            for (Entry* e = t->buckets.get()[i]; e;) {
                Entry* next = e->next;
                delete e;
                e = next;
            }
    old_ = Table{};
    table_ = make_table(kInitialBuckets);
    size_ = 0;
}

}  // namespace kv
