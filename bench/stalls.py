#!/usr/bin/env python3
"""The longest a client waits for a PING while another client fills the server with new keys.

    python3 bench/stalls.py [BINARY] [COMMIT]   (needs redis-benchmark; COMMIT labels the row, default HEAD)

Throughput hides pauses: a single-threaded server that stops for 300 ms to resize its hash
table still posts a good average. Results append to results/stalls.jsonl.
"""
import json
import platform
import socket
import subprocess
import sys
import time
from pathlib import Path

PORT, KEYS = 6395, 4_000_000
binary = sys.argv[1] if len(sys.argv) > 1 else "build/kv-store"
server = subprocess.Popen([binary, "--port", str(PORT)], stderr=subprocess.DEVNULL)
try:
    time.sleep(0.5)
    sock = socket.create_connection(("127.0.0.1", PORT))
    load = subprocess.Popen(["redis-benchmark", "-p", str(PORT), "-c", "10", "-n", str(KEYS), "-r", "1000000000",
                             "-P", "16", "-t", "set", "-q"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    waits = []
    while load.poll() is None:
        start = time.perf_counter()
        sock.sendall(b"PING\r\n")
        sock.recv(64)
        waits.append((time.perf_counter() - start) * 1000)
finally:
    server.kill()
waits.sort()
head = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
commit = sys.argv[2] if len(sys.argv) > 2 else head
row = {"commit": commit, "host": platform.system() + " " + platform.machine(), "new_keys": KEYS,
       "pings": len(waits), "p99_9_ms": round(waits[int(len(waits) * 0.999)], 2), "max_ms": round(waits[-1], 1)}
print(json.dumps(row))
with (Path(__file__).resolve().parents[1] / "results" / "stalls.jsonl").open("a") as f:
    f.write(json.dumps(row) + "\n")
