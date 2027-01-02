"""One test per bug found in review. Each of these failed on the version before the fix."""

import resource
import socket
import subprocess
import time

import pytest
import redis

from conftest import BINARY, Server, free_port


def connect(port: int) -> socket.socket:
    return socket.create_connection(("127.0.0.1", port), timeout=5)


def read_to_end(s: socket.socket) -> bytes:
    data = b""
    while chunk := s.recv(1 << 20):
        data += chunk
    return data


def cpu_seconds(pid: int) -> float:
    out = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    parts = [float(p) for p in out.replace("-", ":").split(":")]
    return sum(p * 60**i for i, p in enumerate(reversed(parts)))


def test_extended_ttl_survives_a_restart(server):
    # A session store: every request pushes the deadline back.
    r = server.client()
    r.set("session", "v", px=200)
    r.expire("session", 1000)
    r.set("kept", "v", px=200)
    r.persist("kept")
    r.set("counter", 5, px=200)
    r.incr("counter")
    server.stop()
    time.sleep(0.3)  # the original deadlines pass while the server is down
    again = Server(server.aof).start()
    try:
        r = again.client()
        assert r.get("session") == b"v" and r.ttl("session") > 900
        assert r.get("kept") == b"v" and r.ttl("kept") == -1
        assert r.get("counter") is None
    finally:
        again.stop()


def test_commands_before_a_half_close_run_and_get_replies(server):
    # What `printf 'SET a 1\r\n' | nc host port` does: send, then close the sending side.
    server.client().set("big", b"x" * 20_000_000)
    with connect(server.port) as s:
        s.sendall(b"SET a 1\r\nGET big\r\n")
        s.shutdown(socket.SHUT_WR)
        time.sleep(0.3)  # the reply doesn't fit the socket buffer, so the server must wait for us
        busy = cpu_seconds(server.proc.pid)
        time.sleep(1)
        assert cpu_seconds(server.proc.pid) - busy < 0.5  # ...without spinning on the closed stream
        assert len(read_to_end(s)) > 20_000_000
    assert server.client().get("a") == b"1"


def test_error_reply_cannot_carry_a_forged_reply(server):
    with connect(server.port) as s:
        s.sendall(b"*1\r\n$8\r\nx\r\n+OK\r\n\r\nQUIT\r\n")
        assert read_to_end(s).count(b"\r\n") == 2  # one error line, one +OK for QUIT


def test_running_out_of_file_descriptors_turns_clients_away(tmp_path):
    port = free_port()
    proc = subprocess.Popen([str(BINARY), "--port", str(port)], stderr=subprocess.DEVNULL,
                            preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64)))
    socks = []
    try:
        time.sleep(0.3)
        socks = [connect(port) for _ in range(80)]
        assert socks[-1].recv(100).startswith(b"-ERR max number of clients")
        time.sleep(1)
        assert cpu_seconds(proc.pid) < 0.5
        socks[0].sendall(b"PING\r\n")
        assert socks[0].recv(100) == b"+PONG\r\n"
    finally:
        for s in socks:
            s.close()
        proc.kill()
        proc.wait()


def test_unauthenticated_client_gets_small_limits(tmp_path):
    s = Server(tmp_path / "a.aof", extra_args=["--requirepass", "pw"]).start()
    try:
        for payload in (b"*1000000\r\n", b"*2\r\n$4\r\nAUTH\r\n$1000000\r\n"):
            with connect(s.port) as c:
                c.sendall(payload)
                assert read_to_end(c).startswith(b"-ERR Protocol error")
        assert s.client(password="pw").set("k", b"x" * 1_000_000)  # normal limits after AUTH
    finally:
        s.stop()


def test_full_disk_stops_the_server_without_acknowledging(tmp_path):
    full = "/dev/full"
    try:
        open(full, "rb").close()
    except OSError:
        pytest.skip("needs /dev/full (Linux)")
    port = free_port()
    proc = subprocess.Popen([str(BINARY), "--port", str(port), "--aof", full], stderr=subprocess.PIPE, text=True)
    time.sleep(0.3)
    with pytest.raises(redis.ConnectionError):
        redis.Redis(port=port, retry=None).set("a", 1)
    _, err = proc.communicate(timeout=5)
    assert proc.returncode == 1 and "AOF write failed" in err  # a clean exit, not an abort


def test_short_lived_keys_are_collected_as_fast_as_they_arrive(server):
    r = server.client()
    for batch in range(10):
        pipe = r.pipeline(transaction=False)
        for i in range(10_000):
            pipe.set(f"{batch}:{i}", "v", px=1)
        pipe.execute()
    time.sleep(2)
    assert r.info().get("db0", {"keys": 0})["keys"] < 5_000  # the old fixed budget left over 90,000


def test_append_logs_only_the_new_bytes(server):
    r = server.client()
    r.set("log", "x" * 100_000)
    pipe = r.pipeline(transaction=False)
    for _ in range(200):
        pipe.append("log", "y")
    pipe.execute()
    assert server.aof.stat().st_size < 200_000  # was 20 MB: the whole value, every time


def test_closing_a_client_during_a_rewrite_is_immediate(tmp_path):
    s = Server(tmp_path / "r.aof", extra_args=["--auto-aof-rewrite-percentage", "0"]).start()
    try:
        r = s.client()
        for i in range(20):
            r.set(f"b{i}", b"z" * 10_000_000)
        with connect(s.port) as c:
            c.sendall(b"PING\r\n")
            assert c.recv(100) == b"+PONG\r\n"
            assert r.bgrewriteaof()
            c.sendall(b"QUIT\r\n")
            start = time.perf_counter()
            assert read_to_end(c) == b"+OK\r\n"
            assert time.perf_counter() - start < 0.1  # the child used to hold the socket open
    finally:
        s.stop()
    assert [p.name for p in tmp_path.iterdir()] == ["r.aof"]  # no temp file left behind
