import csv
import json
import random
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import matplotlib.pyplot as plt

HOST = "localhost"
PORT = 8081
RESULTS_DIR = Path("/Users/a.a.klushin/Study/sharding/benchmarks")
NODES_5 = [("A", 9011), ("B", 9012), ("C", 9013), ("D", 9014), ("E", 9015)]
NODES_4 = NODES_5[:4]

WORKLOAD_DURATION_SEC = 8.0
ADD_NODE_AT_SEC = 3.0
THREADS = 16
SOCKET_TIMEOUT_SEC = 3.0
NUM_KEYS = 10000


def open_socket():
    s = socket.create_connection((HOST, PORT), timeout=SOCKET_TIMEOUT_SEC)
    s.settimeout(SOCKET_TIMEOUT_SEC)
    return s


def send(msg):
    s = open_socket()
    f = s.makefile("rwb", buffering=0)
    f.write((json.dumps(msg) + "\n").encode())
    line = f.readline()
    s.close()
    return json.loads(line.decode())


def setup(strategy, vnodes, nodes):
    info = send({"type": "LIST_NODES", "requestId": str(uuid.uuid4())})
    for n in info.get("clusterInfo", []) or []:
        send({"type": "REMOVE_NODE", "nodeId": n["nodeId"], "requestId": str(uuid.uuid4())})
    for nid, port in nodes:
        send({"type": "ADD_NODE", "nodeId": nid, "host": "localhost", "port": port,
              "requestId": str(uuid.uuid4())})
    send({"type": "SET_STRATEGY", "strategy": strategy, "force": True, "requestId": str(uuid.uuid4())})
    if strategy == "consistent_hashing" and vnodes is not None:
        send({"type": "SET_VNODES", "count": vnodes, "requestId": str(uuid.uuid4())})


def load_keys(n, seed, parallel=16):
    rnd = random.Random(seed)
    keys = [f"{seed}-{rnd.randrange(2**31):08x}-{i:06d}" for i in range(n)]

    def worker(start, end):
        s = open_socket()
        f = s.makefile("rwb", buffering=0)
        try:
            for i in range(start, end):
                msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_PUT",
                       "key": keys[i], "value": f"v{i}"}
                f.write((json.dumps(msg) + "\n").encode())
                f.readline()
        finally:
            s.close()

    chunk = (n + parallel - 1) // parallel
    with ThreadPoolExecutor(max_workers=parallel) as ex:
        list(ex.map(lambda r: worker(*r), [(i * chunk, min(n, (i + 1) * chunk))
                                            for i in range(parallel)]))
    return keys


def workload(keys, threads, duration_sec, t_workload_start_ms, put_ratio=0.2):
    """Returns events: list of (response_t_ms_relative, latency_ms, success)."""
    events = []
    lock = threading.Lock()
    stop_flag = threading.Event()

    def worker(seed_offset):
        local = []
        rnd = random.Random(seed_offset)
        try:
            s = open_socket()
            f = s.makefile("rwb", buffering=0)
        except Exception:
            return
        try:
            while not stop_flag.is_set():
                key = rnd.choice(keys)
                if rnd.random() < put_ratio:
                    msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_PUT",
                           "key": key, "value": "x"}
                else:
                    msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_GET", "key": key}
                t_send = time.time()
                ok = False
                try:
                    f.write((json.dumps(msg) + "\n").encode())
                    line = f.readline()
                    t_recv = time.time()
                    if line:
                        r = json.loads(line.decode())
                        ok = (r.get("status") == "OK"
                              or r.get("errorCode") == "KEY_NOT_FOUND")
                except Exception:
                    t_recv = time.time()
                rel_ms = int(t_recv * 1000) - t_workload_start_ms
                lat_ms = (t_recv - t_send) * 1000
                local.append((rel_ms, lat_ms, ok))
        finally:
            try:
                s.close()
            except Exception:
                pass
        with lock:
            events.extend(local)

    pool = ThreadPoolExecutor(max_workers=threads)
    futs = [pool.submit(worker, i) for i in range(threads)]
    time.sleep(duration_sec)
    stop_flag.set()
    for fut in futs:
        try:
            fut.result(timeout=SOCKET_TIMEOUT_SEC + 1)
        except Exception:
            pass
    pool.shutdown(wait=False, cancel_futures=True)
    return events


def bucketize(events, bucket_ms=200, max_ms=None):
    by_bucket = {}
    for rel_ms, lat_ms, ok in events:
        if rel_ms < 0:
            continue
        if max_ms is not None and rel_ms > max_ms:
            continue
        b = rel_ms // bucket_ms
        by_bucket.setdefault(b, []).append((lat_ms, ok))
    out = []
    for b in sorted(by_bucket.keys()):
        rows = by_bucket[b]
        ops_per_sec = len(rows) / (bucket_ms / 1000)
        avg_lat = sum(l for l, _ in rows) / len(rows)
        ok_pct = 100 * sum(1 for _, ok in rows if ok) / len(rows)
        out.append((int(b * bucket_ms), ops_per_sec, avg_lat, ok_pct))
    return out


def run_scenario(strategy, vnodes, label):
    print(f"\n##### {label} #####")
    setup(strategy, vnodes=vnodes, nodes=NODES_4)
    print("  loading 10000 keys...")
    keys = load_keys(NUM_KEYS, seed=f"live-{strategy}-{uuid.uuid4().hex[:6]}", parallel=16)
    print("  starting workload (read-heavy, 16 threads, 8s)")

    workload_start_ms = int(time.time() * 1000)

    add_offset_ms = [None]

    def add_5th():
        time.sleep(ADD_NODE_AT_SEC)
        nid, port = NODES_5[4]
        ts = int(time.time() * 1000)
        send({"type": "ADD_NODE", "nodeId": nid, "host": "localhost",
              "port": port, "requestId": str(uuid.uuid4())})
        add_offset_ms[0] = ts - workload_start_ms
        print(f"    addNode dispatched at +{add_offset_ms[0]}ms")

    t = threading.Thread(target=add_5th, daemon=True)
    t.start()

    events = workload(keys, threads=THREADS, duration_sec=WORKLOAD_DURATION_SEC,
                      t_workload_start_ms=workload_start_ms)
    t.join(timeout=10)

    series = bucketize(events, bucket_ms=200, max_ms=int(WORKLOAD_DURATION_SEC * 1000))
    print(f"  events={len(events)} buckets={len(series)} (filtered to first 8000ms)")
    return {"series": series, "add_offset_ms": add_offset_ms[0], "events_total": len(events)}


def main():
    results = {}
    for strat, V, label in [
        ("hash_mod_n", None, "hash_mod_n: live add 5th node"),
        ("consistent_hashing", 150, "consistent_hashing V=150: live add 5th node"),
    ]:
        results[strat] = run_scenario(strat, V, label)

    with open(RESULTS_DIR / "live_migration.json", "w") as fp:
        json.dump(results, fp, indent=2)

    with open(RESULTS_DIR / "live_migration.csv", "w", newline="") as fp:
        w = csv.writer(fp)
        w.writerow(["strategy", "bucket_ms", "ops_per_sec", "avg_latency_ms", "ok_rate_pct", "add_offset_ms"])
        for strat, d in results.items():
            for (b, ops, lat, ok) in d["series"]:
                w.writerow([strat, b, f"{ops:.1f}", f"{lat:.2f}", f"{ok:.1f}",
                            d["add_offset_ms"] if d["add_offset_ms"] is not None else ""])

    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    colors = {"hash_mod_n": "tab:blue", "consistent_hashing": "tab:orange"}
    for strat, d in results.items():
        xs = [s[0] for s in d["series"]]
        ops = [s[1] for s in d["series"]]
        ax.plot(xs, ops, marker="o", markersize=4, color=colors[strat], label=strat)
        if d["add_offset_ms"] is not None:
            ax.axvline(d["add_offset_ms"], color=colors[strat], linestyle=":", alpha=0.6,
                       label=f"{strat}: addNode @{d['add_offset_ms']}ms")
    ax.set_xlabel("Time since workload start (ms, 200ms buckets)")
    ax.set_ylabel("Throughput (ops/sec)")
    ax.set_title("Throughput during live node addition (5 nodes total, read-heavy)")
    ax.legend(fontsize=9)
    ax.grid(alpha=0.4)
    fig.tight_layout()
    fig.savefig(RESULTS_DIR / "chart_live_migration.png", dpi=120)
    plt.close(fig)
    print(f"\nSaved {RESULTS_DIR}/chart_live_migration.png")


if __name__ == "__main__":
    main()
