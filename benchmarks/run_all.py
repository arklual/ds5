import csv
import json
import socket
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HOST = "localhost"
PORT = 8081
RESULTS_DIR = Path(__file__).resolve().parent

NODES_5 = [("A", 9011), ("B", 9012), ("C", 9013), ("D", 9014), ("E", 9015)]
NODES_4 = NODES_5[:4]


def conn():
    return socket.create_connection((HOST, PORT), timeout=120)


def send(msg):
    s = conn()
    f = s.makefile("rwb", buffering=0)
    f.write((json.dumps(msg) + "\n").encode())
    line = f.readline()
    s.close()
    return json.loads(line.decode())


def setup_cluster(strategy, vnodes=None, ranges=None, nodes=None):
    info = send({"type": "LIST_NODES", "requestId": str(uuid.uuid4())})
    for n in info.get("clusterInfo", []) or []:
        send({"type": "REMOVE_NODE", "nodeId": n["nodeId"], "requestId": str(uuid.uuid4())})
    for nid, port in (nodes or []):
        send({"type": "ADD_NODE", "nodeId": nid, "host": "localhost", "port": port, "requestId": str(uuid.uuid4())})
    send({"type": "SET_STRATEGY", "strategy": strategy, "force": True, "requestId": str(uuid.uuid4())})
    if strategy == "consistent_hashing" and vnodes is not None:
        send({"type": "SET_VNODES", "count": vnodes, "requestId": str(uuid.uuid4())})
    if strategy == "range" and ranges is not None:
        send({"type": "SET_RANGES", "boundaries": ranges, "requestId": str(uuid.uuid4())})


def load_keys(n, prefix="user", parallel=16):
    def worker(start, end):
        s = conn()
        f = s.makefile("rwb", buffering=0)
        try:
            for i in range(start, end):
                msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_PUT",
                       "key": f"{prefix}:{i:06d}", "value": f"v{i}"}
                f.write((json.dumps(msg) + "\n").encode())
                f.readline()
        finally:
            s.close()
    chunk = (n + parallel - 1) // parallel
    with ThreadPoolExecutor(max_workers=parallel) as ex:
        list(ex.map(lambda r: worker(*r), [(i * chunk, min(n, (i + 1) * chunk)) for i in range(parallel)]))


def workload(total_ops, threads, put_ratio, prefix, key_space):
    import random
    latencies = []
    errors = [0]
    lock = threading.Lock()

    def worker(ops):
        s = conn()
        f = s.makefile("rwb", buffering=0)
        local_lat = []
        try:
            for _ in range(ops):
                key_idx = random.randrange(key_space)
                key = f"{prefix}:{key_idx:06d}"
                if random.random() < put_ratio:
                    msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_PUT", "key": key, "value": f"v{key_idx}"}
                else:
                    msg = {"requestId": str(uuid.uuid4()), "type": "CLIENT_GET", "key": key}
                t0 = time.perf_counter()
                f.write((json.dumps(msg) + "\n").encode())
                line = f.readline()
                t1 = time.perf_counter()
                local_lat.append((t1 - t0) * 1000)
                if line:
                    r = json.loads(line.decode())
                    if r.get("status") != "OK" and r.get("errorCode") != "KEY_NOT_FOUND":
                        with lock:
                            errors[0] += 1
        finally:
            s.close()
        with lock:
            latencies.extend(local_lat)

    ops_per = (total_ops + threads - 1) // threads
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=threads) as ex:
        list(ex.map(worker, [ops_per] * threads))
    duration = time.time() - t0
    if not latencies:
        return None
    sorted_lat = sorted(latencies)
    n = len(sorted_lat)

    def pct(p):
        return sorted_lat[max(0, min(n - 1, int(p * n) - 1))]

    return {
        "totalOps": n,
        "errors": errors[0],
        "durationMs": int(duration * 1000),
        "opsPerSec": n / duration,
        "avgMs": sum(sorted_lat) / n,
        "p50Ms": pct(0.50),
        "p95Ms": pct(0.95),
        "p99Ms": pct(0.99),
    }


def get_stats():
    return send({"type": "STATS", "requestId": str(uuid.uuid4())})["clusterInfo"]


def write_csv(path, rows, fieldnames):
    with open(path, "w", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)


def part_a():
    print("\n##### PART A: Throughput (5 nodes, 10000 ops, 16 threads) #####")
    rows = []
    configs = [("range", None, ["user:002000", "user:004000", "user:006000", "user:008000"]),
               ("hash_mod_n", None, None),
               ("consistent_hashing", 150, None)]
    for strategy, vnodes, ranges in configs:
        setup_cluster(strategy, vnodes=vnodes, ranges=ranges, nodes=NODES_5)
        print(f"\n-- Loading 10000 keys for {strategy} --")
        t0 = time.time()
        load_keys(10000, "user", parallel=16)
        print(f"  loaded in {time.time() - t0:.1f}s")
        s = get_stats()
        print(f"  distribution: {s['perNode']} (stddev/mean={s['stddevOverMean']})")
        for put_ratio, label in [(0.8, "write_heavy"), (0.2, "read_heavy")]:
            print(f"  -- workload putRatio={put_ratio} ({label}) --")
            r = workload(10000, 16, put_ratio, "user", 10000)
            r.update({"strategy": strategy, "putRatio": put_ratio, "label": label})
            rows.append(r)
            print(f"    ops/s={r['opsPerSec']:.0f} avg={r['avgMs']:.2f}ms "
                  f"p50={r['p50Ms']:.2f} p95={r['p95Ms']:.2f} p99={r['p99Ms']:.2f}")
    write_csv(RESULTS_DIR / "part_a_throughput.csv", rows,
              ["strategy", "putRatio", "label", "totalOps", "errors", "durationMs",
               "opsPerSec", "avgMs", "p50Ms", "p95Ms", "p99Ms"])
    return rows


def part_b():
    print("\n##### PART B: Rebalance cost (4 nodes → 5) #####")
    rows = []
    configs = [("range", None, ["e", "l", "s"]),
               ("hash_mod_n", None, None),
               ("consistent_hashing", 150, None)]
    for strategy, vnodes, ranges in configs:
        setup_cluster(strategy, vnodes=vnodes, ranges=ranges, nodes=NODES_4)
        load_keys(10000, "user", parallel=16)
        t0 = time.time()
        if strategy == "range":
            send({"type": "ADD_NODE", "nodeId": "E", "host": "localhost", "port": 9015,
                  "requestId": str(uuid.uuid4())})
            send({"type": "SET_RANGES", "boundaries": ["d", "i", "p", "u"],
                  "requestId": str(uuid.uuid4())})
            mig = send({"type": "MIGRATE_DATA", "requestId": str(uuid.uuid4())})["clusterInfo"]
        else:
            mig = send({"type": "ADD_NODE", "nodeId": "E", "host": "localhost", "port": 9015,
                        "requestId": str(uuid.uuid4())})["clusterInfo"]
        wall_ms = int((time.time() - t0) * 1000)
        total = mig.get("totalKeys", 0)
        moved = mig.get("migrated", 0)
        pct = 100.0 * moved / total if total else 0
        rows.append({"strategy": strategy, "totalKeys": total, "migrated": moved,
                     "migratedPct": pct, "timeMs": mig.get("timeMs", wall_ms), "wallMs": wall_ms})
        print(f"  {strategy}: total={total} migrated={moved} pct={pct:.2f}% timeMs={mig.get('timeMs', wall_ms)}")
    write_csv(RESULTS_DIR / "part_b_rebalance.csv", rows,
              ["strategy", "totalKeys", "migrated", "migratedPct", "timeMs", "wallMs"])
    return rows


def part_c():
    print("\n##### PART C: Vnodes effect on uniformity (5 nodes, 10000 keys) #####")
    rows = []
    for V in [1, 3, 50, 150]:
        setup_cluster("consistent_hashing", vnodes=V, nodes=NODES_5)
        load_keys(10000, "user", parallel=16)
        s = get_stats()
        rows.append({"vnodes": V, **s})
        print(f"  V={V}: stddev/mean={s['stddevOverMean']} max/avg={s['maxOverAvg']} perNode={s['perNode']}")
    flat = [{
        "vnodes": r["vnodes"],
        "totalKeys": r["totalKeys"],
        "mean": r["mean"],
        "stddev": r["stddev"],
        "stddevOverMean": r["stddevOverMean"],
        "maxOverAvg": r["maxOverAvg"],
        "perNode": json.dumps(r["perNode"]),
    } for r in rows]
    write_csv(RESULTS_DIR / "part_c_vnodes.csv", flat,
              ["vnodes", "totalKeys", "mean", "stddev", "stddevOverMean", "maxOverAvg", "perNode"])
    return rows


def load_random_keys(n, seed, parallel=16):
    """Generate n unique keys derived from `seed` so each trial has distinct keys."""
    import random as _r
    rnd = _r.Random(seed)
    keys = [f"{seed}-{rnd.randrange(2**31):08x}-{i:06d}" for i in range(n)]

    def worker(start, end):
        s = conn(); f = s.makefile("rwb", buffering=0)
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
        list(ex.map(lambda r: worker(*r), [(i * chunk, min(n, (i + 1) * chunk)) for i in range(parallel)]))


def migration_trials(num_trials=5):
    print(f"\n##### MIGRATION TRIALS ({num_trials} each, varied key sets) #####")
    rows = []
    for trial in range(num_trials):
        seed = f"trial{trial+1}-{uuid.uuid4().hex[:8]}"
        for strategy, vnodes in [("hash_mod_n", None), ("consistent_hashing", 150)]:
            setup_cluster(strategy, vnodes=vnodes, nodes=NODES_4)
            load_random_keys(5000, seed=seed, parallel=16)
            r = send({"type": "ADD_NODE", "nodeId": "E", "host": "localhost", "port": 9015,
                      "requestId": str(uuid.uuid4())})["clusterInfo"]
            pct = 100.0 * r.get("migrated", 0) / r.get("totalKeys", 1) if r.get("totalKeys") else 0
            rows.append({"trial": trial + 1, "strategy": strategy, "op": "add_4to5",
                         "totalKeys": r.get("totalKeys", 0), "migrated": r.get("migrated", 0),
                         "pct": pct, "timeMs": r.get("timeMs", 0)})
            setup_cluster(strategy, vnodes=vnodes, nodes=NODES_5)
            load_random_keys(5000, seed=seed + "-rm", parallel=16)
            r = send({"type": "REMOVE_NODE", "nodeId": "E", "requestId": str(uuid.uuid4())})["clusterInfo"]
            pct = 100.0 * r.get("migrated", 0) / r.get("totalKeys", 1) if r.get("totalKeys") else 0
            rows.append({"trial": trial + 1, "strategy": strategy, "op": "remove_5to4",
                         "totalKeys": r.get("totalKeys", 0), "migrated": r.get("migrated", 0),
                         "pct": pct, "timeMs": r.get("timeMs", 0)})
    write_csv(RESULTS_DIR / "migration_trials.csv", rows,
              ["trial", "strategy", "op", "totalKeys", "migrated", "pct", "timeMs"])
    print("\n=== Aggregate (mean / median) ===")
    for op in ("add_4to5", "remove_5to4"):
        for strat in ("hash_mod_n", "consistent_hashing"):
            sub = [r for r in rows if r["strategy"] == strat and r["op"] == op]
            if sub:
                pcts = [r["pct"] for r in sub]
                tms = [r["timeMs"] for r in sub]
                print(f"  {op} {strat}: mean={statistics.mean(pcts):.2f}% "
                      f"median={statistics.median(pcts):.2f}% timeMs(mean)={statistics.mean(tms):.0f}")
    return rows


if __name__ == "__main__":
    a = part_a()
    b = part_b()
    c = part_c()
    t = migration_trials(num_trials=5)
    with open(RESULTS_DIR / "results.json", "w") as fp:
        json.dump({"part_a": a, "part_b": b, "part_c": c, "migration_trials": t}, fp, indent=2)
    print(f"\nAll results written to {RESULTS_DIR}")
