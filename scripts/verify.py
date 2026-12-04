"""Build, crash, recover, and reconcile the real queue with an independent model."""

import argparse
import hashlib
import json
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from queue import Queue
from threading import Thread

ROOT = Path(__file__).resolve().parents[1]
STAGES = ("after_claim", "before_effect_commit", "after_effect_commit", "after_ack")


def command(args, *, cwd=ROOT, data=None):
    result = subprocess.run(args, cwd=cwd, input=data, text=True, capture_output=True, timeout=300)
    if result.returncode:
        raise RuntimeError(f"{Path(str(args[0])).name} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip()


def cli(binary, db, action, data=None):
    return json.loads(command([binary, "-db", db, action], data=data))


def ingest(binary, db, events):
    return cli(binary, db, "ingest", "".join(json.dumps(row) + "\n" for row in events))


def audit(db, expected):
    # IDs, payloads and per-sensor counts are compared to the input, independently
    # of the Go status query. A duplicate in one sensor cannot mask a lost effect in another.
    with closing(sqlite3.connect(db)) as conn:
        jobs = dict(conn.execute("SELECT id,sensor FROM jobs WHERE done=1"))
        receipts = {row[0] for row in conn.execute("SELECT job_id FROM receipts")}
        totals = dict(conn.execute("SELECT sensor,observations FROM totals"))
        attempts = conn.execute("SELECT SUM(attempts) FROM jobs").fetchone()[0]
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == len(expected)
        assert jobs == expected and receipts == set(expected)
        assert totals == dict(Counter(expected.values()))
        assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert conn.execute("PRAGMA foreign_key_check").fetchone() is None
    return {
        "done": len(jobs),
        "receipts": len(receipts),
        "observations": sum(totals.values()),
        "attempts": attempts,
    }


def stop_worker(test_binary, db, stage):
    env = {**os.environ, "RQ_TEST_DB": str(db), "RQ_TEST_STAGE": stage}
    process = subprocess.Popen(
        [test_binary, "-test.run=^TestCrashWorker$"],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    messages = Queue()

    def read():
        for line in process.stdout:
            messages.put(line.strip())
        messages.put(None)

    thread = Thread(target=read, daemon=True)
    thread.start()
    try:
        line = messages.get(timeout=20)
        if line != "CHECKPOINT " + stage:
            raise RuntimeError(f"Worker missed {stage}: {line}")
        process.kill()
        if process.wait(timeout=10) == 0:
            raise RuntimeError("Worker exited normally")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        thread.join(timeout=5)
        process.stdin.close()
        process.stdout.close()


def crash_trial(folder, binary, helper, stage, index):
    db = folder / f"crash-{index}.sqlite"
    event = {"id": f"event-{index}", "sensor": "north"}
    ingest(binary, db, [event])
    stop_worker(helper, db, stage)
    before = cli(binary, db, "status")
    committed = int(stage in ("after_effect_commit", "after_ack"))
    assert before == {
        "jobs": 1,
        "done": int(stage == "after_ack"),
        "receipts": committed,
        "observations": committed,
        "deliveries": 1,
    }, (stage, before)
    deadline = time.monotonic() + 12
    while cli(binary, db, "drain")["done"] != 1:
        if time.monotonic() > deadline:
            raise RuntimeError("Redelivery timed out")
        time.sleep(0.1)
    after = audit(db, {event["id"]: "north"})
    assert after["attempts"] == (1 if stage == "after_ack" else 2)
    return {"checkpoint": stage, "before_retry": before, "after_recovery": after}


def load_trial(folder, binary, workers, count, index, seed):
    db = folder / f"burst-{index}.sqlite"
    expected = {f"event-{i}": f"sensor-{i % 13}" for i in range(count)}
    events = [{"id": key, "sensor": value} for key, value in expected.items()]
    events += events[::5]
    random.Random(seed).shuffle(events)
    ingest(binary, db, events)
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(cli, binary, db, "drain") for _ in range(workers)]
        for future in futures:
            future.result()
    seconds = time.perf_counter() - started
    after = audit(db, expected)
    return {
        "workers": workers,
        "jobs": count,
        "input_rows": len(events),
        "seed": seed,
        "elapsed_seconds": seconds,
        "jobs_per_second": count / seconds,
        "audit": after,
    }


def mutation(folder):
    # Emulate a realistic lost deduplication check and require the takeover test to reject it.
    dest = folder / "mutant"
    dest.mkdir()
    for name in ("go.mod", "go.sum"):
        shutil.copy(ROOT / name, dest / name)
    shutil.copytree(ROOT / "internal", dest / "internal")
    src = dest / "internal/queue/store.go"
    code = src.read_text(encoding="utf-8")
    needle = "if inserted == 1 {"
    assert code.count(needle) == 1
    src.write_text(code.replace(needle, "if inserted >= 0 {"), encoding="utf-8")
    result = subprocess.run(
        [
            "go",
            "test",
            "./internal/queue",
            "-run",
            "^TestFencingAndExactlyOnceAfterTakeover$",
            "-count=1",
        ],
        cwd=dest,
        text=True,
        capture_output=True,
        timeout=300,
    )
    if (
        result.returncode != 1
        or "FAIL: TestFencingAndExactlyOnceAfterTakeover" not in result.stdout
        or "{1 1 1 2 2}" not in result.stdout
    ):
        raise RuntimeError(
            "Mutation did not produce the expected double count: " + result.stdout + result.stderr
        )
    return {
        "mutation": "increment on replayed receipt",
        "test": "TestFencingAndExactlyOnceAfterTakeover",
        "observed_observations": 2,
        "expected_observations": 1,
        "outcome": "rejected",
    }


def summary(report):
    medians = {}
    for workers in (1, 4):
        rates = [row["jobs_per_second"] for row in report["load"] if row["workers"] == workers]
        medians[workers] = statistics.median(rates)
    return (
        f"{len(report['crashes'])} process kills across {len(STAGES)} boundaries. "
        f"{len(report['load'])} load runs of {report['load'][0]['jobs']} unique jobs each. "
        f"Median drain throughput: {medians[1]:.1f} jobs/s with one worker, "
        f"{medians[4]:.1f} with four."
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--full", action="store_true", help="repeat each crash and load case three times"
    )
    parser.add_argument("--output", type=Path, help="save raw results when every check passes")
    args = parser.parse_args()
    if not __debug__:
        raise SystemExit("Use Python without -O to enable reconciliation assertions")
    committed = ROOT / "results/local.json"
    if committed.exists():
        recorded = summary(json.loads(committed.read_text(encoding="utf-8")))
        assert recorded in (ROOT / "README.md").read_text(encoding="utf-8").splitlines()
    command(["go", "vet", "./..."])
    command(["go", "test", "-count=1", "./..."])
    suffix = ".exe" if os.name == "nt" else ""
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        binary, helper = (folder / (name + suffix) for name in ("relayqueue", "worker-test"))
        command(["go", "build", "-o", binary, "./cmd/relayqueue"])
        command(["go", "test", "-c", "-o", helper, "./internal/queue"])
        stages = list(STAGES) * (3 if args.full else 1)
        workers = [1, 4] * (3 if args.full else 1)
        random.Random(7301).shuffle(stages)
        random.Random(1703).shuffle(workers)
        print("Running forced termination and recovery checks", flush=True)
        crashes = [crash_trial(folder, binary, helper, stage, i) for i, stage in enumerate(stages)]
        print("Running multiprocess drain and independent SQL audit", flush=True)
        load = [
            load_trial(folder, binary, n, 256 if args.full else 32, i, 9300 + i)
            for i, n in enumerate(workers)
        ]
        rejected = mutation(folder)
    source = hashlib.sha256()
    for path in sorted(
        [*ROOT.glob("**/*.go"), ROOT / "go.mod", ROOT / "go.sum", Path(__file__).resolve()]
    ):
        source.update(path.relative_to(ROOT).as_posix().encode() + b"\0")
        source.update(path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "go": command(["go", "version"]),
        "python": platform.python_version(),
        "source_sha256": source.hexdigest(),
        "go_sum_sha256": hashlib.sha256(
            (ROOT / "go.sum").read_bytes().replace(b"\r\n", b"\n")
        ).hexdigest(),
        "crashes": crashes,
        "load": load,
        "negative_control": rejected,
    }
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(summary(report))


if __name__ == "__main__":
    main()
