// The single-threaded event loop: accept clients, read commands, run them, write replies.
//
// One thread serves every client. That works because each command is tiny
// (a hash-map lookup) and the thread never blocks: sockets are non-blocking and
// the poller says which ones are ready. No locks are needed, since only one
// command ever runs at a time.
#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <unordered_map>

#include "aof.h"
#include "commands.h"
#include "poller.h"
#include "store.h"

namespace kv {

struct ServerConfig {
    std::string bind = "127.0.0.1";
    int port = 6380;
    std::string aof_path;  // empty = no persistence
    FsyncPolicy fsync = FsyncPolicy::EverySec;
    size_t max_clients = 10000;
    std::string requirepass;  // non-empty: clients must AUTH before any other command
    // A client whose unsent replies exceed this many bytes is disconnected (it isn't
    // reading). 0 = unlimited, which is Redis's default for normal clients.
    size_t max_output_buffer = 512 * 1024 * 1024;
    // Auto-rewrite the AOF once it has grown this many percent past its size after the
    // last rewrite (and is at least aof_rewrite_min_size). 0 disables. Same knobs as Redis.
    int auto_aof_rewrite_percentage = 100;
    size_t auto_aof_rewrite_min_size = 64 * 1024 * 1024;
};

class Server {
public:
    explicit Server(ServerConfig config);
    ~Server();
    void run();   // blocks until stop() (or SIGINT/SIGTERM)
    void stop() { running_ = false; }
    size_t replayed() const { return replayed_; }

private:
    struct Conn {
        std::string in;
        std::string out;
        size_t out_pos = 0;
        bool watch_read = true;    // what the poller currently watches this socket for
        bool watch_write = false;
        bool eof = false;          // the client has finished sending (but may still be reading)
        bool close_after_write = false;
        Command cmd;  // reused for every command on this connection
        ParseProgress progress;  // how much of a partial command is already in cmd
        std::string parse_error;
        bool authed = false;
        int proto = 2;  // RESP version negotiated with HELLO
    };

    // Handles AUTH and blocks everything else until the connection has authenticated.
    // Returns true if the command was fully handled here.
    bool check_auth(Conn& c, int fd);
    void hello(Conn& c, int fd);

    void accept_clients();
    void on_readable(int fd);
    bool flush_conn(int fd, Conn& c);  // false if the connection should be closed
    void close_conn(int fd);
    bool start_rewrite();  // false if one is already running; throws if it can't start
    void expire_keys();
    void raise_fd_limit();

    ServerConfig config_;
    Store store_;
    std::unique_ptr<Aof> aof_;
    Engine engine_;
    std::unique_ptr<Poller> poller_;
    int listen_fd_ = -1;
    std::unordered_map<int, Conn> conns_;
    std::atomic<bool> running_{false};
    size_t replayed_ = 0;
};

}  // namespace kv
