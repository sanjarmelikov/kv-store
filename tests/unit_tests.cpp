// Unit tests for the parser, store, commands and AOF. No framework: CHECK records
// failures and main() reports them, so the build has no dependencies.
#include <unistd.h>

#include <cstdio>
#include <iostream>
#include <random>
#include <string>
#include <unordered_map>

#include "aof.h"
#include "commands.h"
#include "dict.h"
#include "resp.h"
#include "store.h"

static int failures = 0;
#define CHECK(cond)                                                                    \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            ++failures;                                                                \
            std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK failed: " #cond "\n"; \
        }                                                                              \
    } while (0)

using namespace kv;

static Millis fake_now = 1'000'000;
static Millis fake_clock() { return fake_now; }

static std::string run(Engine& e, Command cmd) {
    std::string out;
    e.execute(cmd, out);
    return out;
}

void test_parser() {
    auto r = parse_command("*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    CHECK(r.status == ParseStatus::Ok && r.command == Command({"GET", "foo"}) && r.consumed == 22);

    // Every strict prefix of a valid command is "incomplete", never an error or a wrong parse.
    std::string full = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
    for (size_t i = 0; i < full.size(); ++i) CHECK(parse_command(full.substr(0, i)).status == ParseStatus::Incomplete);

    // Pipelining: two commands in one buffer parse one after the other.
    std::string two = "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
    auto first = parse_command(two);
    CHECK(first.status == ParseStatus::Ok);
    CHECK(parse_command(std::string_view(two).substr(first.consumed)).status == ParseStatus::Ok);

    // Binary-safe: values may contain \r\n and NUL bytes.
    std::string bin("*2\r\n$4\r\nECHO\r\n$4\r\na\r\n\0\r\n", 24);  // 24 bytes incl. the NUL
    CHECK(parse_command(bin).command[1] == std::string("a\r\n\0", 4));

    CHECK(parse_command("PING\r\n").command == Command({"PING"}));      // inline
    CHECK(parse_command("set  a   b\n").command == Command({"set", "a", "b"}));
    CHECK(parse_command("*1\r\n$x\r\n").status == ParseStatus::Error);
    CHECK(parse_command("*1\r\n$3\r\nabcXY").status == ParseStatus::Error);  // bad terminator
    CHECK(parse_command("*-5\r\n").status == ParseStatus::Error);
    CHECK(encode_command({"SET", "a", "b"}) == "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n");
}

void test_store_ttl() {
    fake_now = 1'000'000;
    Store s(fake_clock);
    s.set("a", "1");
    s.set("b", "2", fake_now + 100);
    CHECK(s.ttl_ms("a") == -1 && s.ttl_ms("b") == 100 && s.ttl_ms("zzz") == -2);
    fake_now += 100;
    CHECK(!s.get("b"));  // lazy expiry on read
    CHECK(s.size() == 1);

    // Active expiry: 1000 keys expire, nobody reads them, the sampler still removes them.
    for (int i = 0; i < 1000; ++i) s.set("k" + std::to_string(i), "v", fake_now + 10);
    s.set("keep", "v", fake_now + 1'000'000);
    fake_now += 10;
    size_t removed = 0;
    for (int i = 0; i < 200 && s.volatile_count() > 1; ++i) removed += s.expire_cycle();
    CHECK(removed == 1000 && s.volatile_count() == 1);

    s.set("p", "v", fake_now + 50);
    CHECK(s.persist("p") && s.ttl_ms("p") == -1 && !s.persist("p"));
    s.set("p", "v", fake_now + 50);
    s.set("p", "w");  // plain SET clears the deadline
    CHECK(s.ttl_ms("p") == -1);
}

void test_parser_resumes_and_limits() {
    // Feed a command one byte at a time through one ParseProgress, as the server does.
    std::string full = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
    Command cmd = {"left", "over", "from", "a", "longer", "command"};
    ParseProgress progress;
    size_t consumed = 0;
    std::string error;
    for (size_t i = 1; i < full.size(); ++i)
        CHECK(parse_command_into(full.substr(0, i), cmd, consumed, error, progress) == ParseStatus::Incomplete);
    CHECK(progress.args_done == 2);  // earlier arguments were kept, not parsed again
    CHECK(parse_command_into(full, cmd, consumed, error, progress) == ParseStatus::Ok);
    CHECK(cmd == Command({"SET", "k", "hello"}) && consumed == full.size() && progress.pos == 0);

    // A claimed argument count allocates nothing until the arguments arrive.
    Command fresh;
    CHECK(parse_command_into("*1000000\r\n", fresh, consumed, error, progress) == ParseStatus::Incomplete);
    CHECK(fresh.capacity() == 0);

    ParseProgress p1, p2;
    CHECK(parse_command_into("*11\r\n", fresh, consumed, error, p1, kUnauthenticatedLimits) == ParseStatus::Error);
    CHECK(parse_command_into("*1\r\n$16385\r\n", fresh, consumed, error, p2, kUnauthenticatedLimits) ==
          ParseStatus::Error);
    CHECK(parse_command("*" + std::string(40, '1')).status == ParseStatus::Error);  // no line this long is a number

    std::string out;
    reply_error(out, "ERR bad 'x\r\n+OK'");
    CHECK(out == "-ERR bad 'x  +OK'\r\n");  // quoted input can't forge a second reply
}

void test_dict() {
    // Input and key from the SipHash paper's test vector. The expected value is the 1-3 variant's,
    // from an independent Python version that reproduces the paper's own 2-4 result.
    std::string input;
    for (char c = 0; c < 15; ++c) input += c;
    CHECK(siphash13(input, 0x0706050403020100ULL, 0x0f0e0d0c0b0a0908ULL) == 0xd320d86d2a519956ULL);
    CHECK(siphash13("abc", 1, 2) == siphash13("abc", 1, 2) && siphash13("abc", 1, 2) != siphash13("abc", 1, 3));
    CHECK(siphash13("", 1, 2) != siphash13(std::string_view("\0", 1), 1, 2));

    // Random operations against std::unordered_map, through many resizes.
    Dict d;
    std::unordered_map<std::string, std::string> model;
    std::mt19937 rng(7);
    bool saw_resize = false;
    for (int i = 0; i < 200'000; ++i) {
        std::string key = "k" + std::to_string(rng() % 50'000);
        if (rng() % 4 == 0) {
            Entry* e = d.find(key);
            CHECK((e != nullptr) == (model.erase(key) == 1));
            if (e) d.erase(e);
        } else {
            d.find_or_insert(key)->value = model[key] = std::to_string(i);
        }
        saw_resize |= d.resizing();
    }
    CHECK(saw_resize && d.size() == model.size());
    for (const auto& [key, value] : model) CHECK(d.find(key) && d.find(key)->value == value);
    size_t visited = 0;
    d.for_each([&](const Entry& e) { visited += model.count(e.key); });
    CHECK(visited == model.size());

    // Entries stay put while the table resizes around them, and idle steps finish a resize.
    Dict e;
    Entry* first = e.find_or_insert("first");
    for (int i = 0; !e.resizing() || i < 5000; ++i) e.find_or_insert("x" + std::to_string(i));
    CHECK(e.find("first") == first);
    e.resize_step(SIZE_MAX);
    CHECK(!e.resizing() && e.find("first") == first);
    e.clear();
    CHECK(e.size() == 0 && !e.find("first"));
}

void test_expiry_edges() {
    fake_now = 1'000'000;
    Store s(fake_clock);
    Engine e(s);
    run(e, {"SET", "k", "v"});
    std::string huge = "9223372036854775807";  // n * 1000 would overflow
    for (const char* name : {"EXPIRE", "PEXPIRE", "EXPIREAT"})
        CHECK(run(e, {name, "k", huge}).rfind("-ERR invalid expire time", 0) == 0);
    CHECK(run(e, {"SET", "k", "v", "EX", huge}).rfind("-ERR invalid expire time", 0) == 0);
    CHECK(run(e, {"TTL", "k"}) == ":-1\r\n");  // untouched
    CHECK(run(e, {"EXPIREAT", "k", "0"}) == ":1\r\n" && run(e, {"EXISTS", "k"}) == ":0\r\n");
}

// Run `write`, wait past the short deadlines it set, then restart from the AOF.
template <typename F>
static std::string replayed(F write, Command query) {
    char path[] = "/tmp/kvstore_aof_XXXXXX";
    close(mkstemp(path));
    fake_now = 1'000'000;
    {
        Store s(fake_clock);
        Aof aof(path, FsyncPolicy::No);
        Engine e(s, &aof);
        write(e);
    }
    fake_now += 1'000'000;
    Store s(fake_clock);
    Aof aof(path, FsyncPolicy::No);
    Engine e(s, &aof);
    aof.replay([&](const Command& c) { e.replay(c); });
    unlink(path);
    return run(e, query);
}

void test_replay_does_not_apply_old_deadlines_early() {
    // By restart time the first deadline is long past, but it had been extended or removed.
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "v", "PX", "100"}); run(e, {"EXPIRE", "k", "99999"}); },
                   {"GET", "k"}) == "$1\r\nv\r\n");
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "v", "PX", "100"}); run(e, {"PERSIST", "k"}); },
                   {"GET", "k"}) == "$1\r\nv\r\n");
    // INCR and APPEND on a key with a deadline must not bring it back without one.
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "5", "PX", "100"}); run(e, {"INCR", "k"}); },
                   {"EXISTS", "k"}) == ":0\r\n");
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "v", "PX", "100"}); run(e, {"APPEND", "k", "w"}); },
                   {"EXISTS", "k"}) == ":0\r\n");
    // A key recreated after it expired starts from nothing and has no deadline.
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "5", "PX", "100"}); fake_now += 200; run(e, {"INCR", "k"}); },
                   {"GET", "k"}) == "$1\r\n1\r\n");
    CHECK(replayed([](Engine& e) { run(e, {"SET", "k", "v", "PX", "100"}); fake_now += 200; run(e, {"APPEND", "k", "w"}); },
                   {"GET", "k"}) == "$1\r\nw\r\n");
}

void test_glob() {
    CHECK(glob_match("*", "anything") && glob_match("user:*", "user:42") && !glob_match("user:*", "usr:1"));
    CHECK(glob_match("h?llo", "hello") && glob_match("h[ae]llo", "hallo") && !glob_match("h[^e]llo", "hello"));
    CHECK(glob_match("h[a-c]t", "hbt") && glob_match("a\\*b", "a*b") && !glob_match("a\\*b", "axb"));
    CHECK(glob_match("*a*b*", "xxaYYbzz") && !glob_match("*a*b", "xxaYYbzz"));
}

void test_commands() {
    fake_now = 5'000'000;
    Store s(fake_clock);
    Engine e(s);
    CHECK(run(e, {"PING"}) == "+PONG\r\n");
    CHECK(run(e, {"set", "k", "v"}) == "+OK\r\n");  // command names are case-insensitive
    CHECK(run(e, {"GET", "k"}) == "$1\r\nv\r\n");
    CHECK(run(e, {"GET", "nope"}) == "$-1\r\n");
    CHECK(run(e, {"SET", "k", "x", "NX"}) == "$-1\r\n");  // exists, NX refuses
    CHECK(run(e, {"SET", "new", "x", "XX"}) == "$-1\r\n");
    CHECK(run(e, {"SET", "t", "v", "EX", "10"}) == "+OK\r\n" && run(e, {"TTL", "t"}) == ":10\r\n");
    CHECK(run(e, {"SET", "t", "v", "EX", "0"}).rfind("-ERR invalid expire", 0) == 0);
    CHECK(run(e, {"INCR", "n"}) == ":1\r\n" && run(e, {"INCRBY", "n", "41"}) == ":42\r\n");
    CHECK(run(e, {"DECRBY", "n", "2"}) == ":40\r\n" && run(e, {"DECR", "n"}) == ":39\r\n");
    CHECK(run(e, {"INCR", "k"}).rfind("-ERR value is not an integer", 0) == 0);
    run(e, {"SET", "max", "9223372036854775807"});
    CHECK(run(e, {"INCR", "max"}).rfind("-ERR increment", 0) == 0);
    CHECK(run(e, {"MSET", "a", "1", "b", "2"}) == "+OK\r\n");
    CHECK(run(e, {"MGET", "a", "zz", "b"}) == "*3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n");
    CHECK(run(e, {"APPEND", "a", "23"}) == ":3\r\n" && run(e, {"STRLEN", "a"}) == ":3\r\n");
    CHECK(run(e, {"EXISTS", "a", "b", "zz"}) == ":2\r\n" && run(e, {"DEL", "a", "zz"}) == ":1\r\n");
    CHECK(run(e, {"EXPIRE", "b", "5"}) == ":1\r\n" && run(e, {"PTTL", "b"}) == ":5000\r\n");
    CHECK(run(e, {"PERSIST", "b"}) == ":1\r\n" && run(e, {"TTL", "b"}) == ":-1\r\n");
    run(e, {"SET", "ttl", "1", "PX", "100"});
    CHECK(run(e, {"INCR", "ttl"}) == ":2\r\n" && run(e, {"PTTL", "ttl"}) == ":100\r\n");  // INCR keeps TTL
    CHECK(run(e, {"KEYS", "m*"}) == "*1\r\n$3\r\nmax\r\n");
    CHECK(run(e, {"GET"}) == "-ERR wrong number of arguments for 'get' command\r\n");
    CHECK(run(e, {"BOGUS"}) == "-ERR unknown command 'BOGUS'\r\n");
    CHECK(run(e, {"FLUSHALL"}) == "+OK\r\n" && run(e, {"DBSIZE"}) == ":0\r\n");
}

void test_aof_round_trip_and_torn_tail() {
    char path[] = "/tmp/kvstore_aof_XXXXXX";
    int fd = mkstemp(path);
    close(fd);
    fake_now = 9'000'000;
    {
        Store s(fake_clock);
        Aof aof(path, FsyncPolicy::No);
        Engine e(s, &aof);
        run(e, {"SET", "a", "1"});
        run(e, {"SET", "ttl", "x", "EX", "100"});  // logged with an absolute deadline
        run(e, {"INCR", "a"});
        run(e, {"DEL", "missing"});  // deletes nothing: not logged
        run(e, {"SET", "gone", "1"});
        run(e, {"DEL", "gone"});
        aof.flush();
    }
    // Simulate a crash mid-write: half a command at the end of the file.
    FILE* f = fopen(path, "a");
    fputs("*3\r\n$3\r\nSET\r\n$1\r\nz", f);
    fclose(f);

    fake_now += 50'000;  // restart 50 seconds later
    Store s(fake_clock);
    Aof aof(path, FsyncPolicy::No);
    Engine e(s, &aof);
    size_t n = aof.replay([&](const Command& c) { e.replay(c); });
    CHECK(n == 5);  // SET, SET PXAT, SET KEEPTTL (from INCR), SET gone, DEL gone
    CHECK(s.get("a") == std::optional<std::string>("2"));
    CHECK(s.ttl_ms("ttl") == 50'000);  // 100s deadline, 50s later: the clock didn't restart
    CHECK(!s.exists("gone") && !s.exists("z"));
    unlink(path);
}

int main() {
    test_parser();
    test_store_ttl();
    test_parser_resumes_and_limits();
    test_dict();
    test_expiry_edges();
    test_replay_does_not_apply_old_deadlines_early();
    test_glob();
    test_commands();
    test_aof_round_trip_and_torn_tail();
    if (failures) {
        std::cerr << failures << " check(s) failed\n";
        return 1;
    }
    std::cout << "all unit tests passed\n";
    return 0;
}
