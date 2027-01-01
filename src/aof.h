// Append-only file (AOF): durability by logging every write command.
//
// Each write is appended in RESP form; on startup the file is replayed to
// rebuild the keyspace. Writes are buffered during an event-loop pass and
// written to the file *before* any reply is sent, so a write the client saw
// acknowledged is at least in the OS page cache. That survives the server
// process crashing (kill -9). Surviving a power loss needs fsync, which the
// policy controls:
//   always   - fsync before replying: nothing acknowledged is ever lost; slowest
//   everysec - fsync about once a second: lose at most ~1s of writes on power loss
//   no       - let the OS decide when to flush; fastest
#pragma once

#include <functional>
#include <initializer_list>
#include <string>
#include <string_view>

#include "resp.h"
#include "store.h"

namespace kv {

enum class FsyncPolicy { Always, EverySec, No };

FsyncPolicy parse_fsync_policy(const std::string& s);  // throws std::invalid_argument

class Aof {
public:
    Aof(std::string path, FsyncPolicy policy);
    ~Aof();
    Aof(const Aof&) = delete;
    Aof& operator=(const Aof&) = delete;

    // Replay the file, calling `apply` for each command. A torn final command
    // (the process died mid-write) is cut off so the file is valid again.
    // Returns the number of commands replayed. Throws on real corruption.
    size_t replay(const std::function<void(const Command&)>& apply);

    // Buffer a command, encoding straight into the buffer. Takes views, so callers can log a
    // key and value without copying them first.
    void append(std::initializer_list<std::string_view> cmd) { append_args(cmd); }
    void append(const Command& cmd) { append_args(cmd); }
    void flush();                     // write the buffer (and fsync if policy is Always)
    void tick();                      // called periodically: fsync if EverySec and a second has passed

    size_t bytes_written() const { return written_; }

    // ---- rewrite (compaction), Redis-style ----
    // Start a rewrite: fork a child that writes the store's current state to a temp
    // file; from now on, appended commands are also kept in a rewrite buffer.
    // Returns false (and does nothing) if a rewrite is already running.
    // Throws if fork() fails. `in_child` runs first in the child, to close what it inherited.
    bool begin_rewrite(Store& store, const std::function<void()>& in_child = {});
    // Called periodically by the event loop: if the child finished, append the
    // rewrite buffer to its file, fsync, and atomically replace the AOF with it.
    void poll_rewrite();
    bool rewriting() const { return child_ > 0; }
    bool rewrite_failed_recently() const { return last_failure_ && now_ms() - last_failure_ < 60'000; }
    size_t size_after_last_rewrite() const { return base_size_; }

private:
    template <typename Args>
    void append_args(const Args& args) {
        size_t start = buf_.size();
        reply_array_header(buf_, args.size());
        for (const auto& arg : args) reply_bulk(buf_, arg);
        // The rewriting child's snapshot won't contain this write, so keep a copy for its file.
        if (child_ > 0) rewrite_buf_.append(buf_, start, std::string::npos);
    }

    void sync();             // fsync the AOF, throwing if the disk refuses
    void abandon_rewrite();  // drop a rewrite that can't finish; the current AOF stays in use
    Millis last_failure_ = 0;  // when a rewrite last failed, so auto-rewrite doesn't retry in a tight loop

    int child_ = -1;               // pid of the rewriting child, or -1
    std::string rewrite_path_;
    std::string rewrite_buf_;      // commands appended since the fork
    size_t base_size_ = 0;         // AOF size right after the last rewrite (for auto-rewrite)
    std::string path_;
    FsyncPolicy policy_;
    int fd_ = -1;
    std::string buf_;
    size_t written_ = 0;
    Millis last_fsync_ = 0;
    bool dirty_ = false;  // written since the last fsync
    bool failed_ = false;  // a write or fsync failed: the destructor must not try again
};

}  // namespace kv
