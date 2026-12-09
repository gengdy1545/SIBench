#!/usr/bin/env python3
"""Run the Java RocksDB-Cloud NFS check, retaining ACK, SIGKILL and resource evidence.

Usage: python3 src/test/native/nfs_backend_poc.py RUN_DIRECTORY --java JDK17/bin/java
RUN_DIRECTORY/run.json declares fresh build/CFS/object paths and bounded execution.
The Java check owns the input and value oracle; this file only orchestrates processes.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import queue
import signal
import subprocess
import threading
import time


def save(path, value):
    with path.open("x") as output:
        json.dump(value, output, indent=2)
        output.write("\n")


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def inventory(path):
    return {str(p.relative_to(path)): p.stat().st_size
            for p in sorted(path.rglob("*")) if p.is_file()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--java", required=True)
    args = parser.parse_args()
    run = args.run.resolve()
    info = json.loads((run / "run.json").read_text())
    if set(info["libraries"]) != {"rocksdb_cloud"}:
        raise ValueError("The NFS PoC supports only RocksDB-Cloud; SlateDB uses object storage only")
    java_build = Path(info["java_build"])
    nfs_root = Path(info["cfs_root"])
    if (run / "summary.json").exists() or nfs_root.exists():
        raise RuntimeError("PoC requires fresh result and NFS paths")
    nfs_root.mkdir(parents=True)
    timeout = info["execution_timeout_seconds"]
    teardown = info["teardown_timeout_seconds"]
    cp = os.pathsep.join([str(java_build / "test-classes"), str(java_build / "classes"),
                          (run / "classpath.txt").read_text().strip()])
    cpus = ",".join(map(str, sorted(os.sched_getaffinity(0))[:4]))
    libraries = {engine: Path(path) for engine, path in info["libraries"].items()}
    engine_options = info["engine_options"]
    if set(engine_options) != set(libraries):
        raise ValueError("engine_options must cover exactly the selected libraries")
    identity = {"libraries": {str(p): sha(p) for p in libraries.values()},
                "java": subprocess.check_output([args.java, "-version"], stderr=subprocess.STDOUT, text=True),
                "cpu_affinity": cpus, "java_heap": "512m",
                "classes": {str(p.relative_to(java_build)): sha(p)
                            for folder in ["classes", "test-classes"]
                            for p in sorted((java_build / folder).rglob("*.class"))},
                "classpath_artifacts": {p: sha(Path(p)) for p in cp.split(os.pathsep) if Path(p).is_file()}}
    save(run / "executed-artifacts.json", identity)
    summary = {"scope": info["scope"], "backends": {}}
    for engine, library in libraries.items():
        folder = run / engine
        path = nfs_root / engine
        entry = {"status": "running", "nfs_path": str(path),
                 "object_uri": info["uri_root"] + "/" + engine}
        summary["backends"][engine] = entry
        active = []
        try:
            config = ("schema_version: 1\npurpose: index_service\nexecution:\n"
                      "  read_threads: 4\n  write_threads: 4\n"
                      f"  statistics: {folder / 'service-stats.jsonl'}\nservice:\n"
                      f"  backend: {engine}\n  path: {path}\n  port: 50551\n  value: row_id\n"
                      f"  storage: {entry['object_uri']}\n")
            seed_config = folder / "seed.yaml"
            write_config = folder / "durable.yaml"
            engine_config = "engine: " + json.dumps(engine_options[engine]) + "\n"
            seed_config.write_text(config + "  wal: false\n" + engine_config)
            write_config.write_text(config + "  wal: true\n  reopen: true\n" + engine_config)

            def launch(phase, label=None):
                label = label or phase
                trace = folder / (label + ".syscalls")
                command = ["/usr/bin/time", "-v", "-o", str(folder / (label + ".resources.txt")),
                           "taskset", "-c", cpus, "strace", "-f", "-ttt", "-yy",
                           "-e", "trace=fsync,fdatasync,openat,flock,fcntl", "-o", str(trace),
                           args.java, "-Xmx512m", "-XX:ActiveProcessorCount=4",
                           "-Dsibench." + engine + ".library=" + str(library), "-cp", cp,
                           "org.sibench.adapters.NfsBackendCheck", str(run / "runtime.yaml"),
                           str(seed_config if phase == "seed" else write_config), phase,
                           str(folder / (label + ".json"))]
                save(folder / (label + ".command.json"), command)
                errors = (folder / (label + ".stderr.log")).open("x")
                process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                           stderr=errors, text=True, start_new_session=True)
                active.append((process, errors))
                return process

            def finish(process, label):
                try:
                    stdout, _ = process.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=teardown)
                    raise RuntimeError(label + " exceeded its execution budget")
                (folder / (label + ".stdout.log")).write_text(stdout)
                if process.returncode:
                    raise RuntimeError(f"{label} exited {process.returncode}; see its stderr log")

            print(engine + ": seed", flush=True)
            finish(launch("seed"), "seed")
            files = inventory(path)
            save(folder / "seed-nfs-files.json", files)
            ssts = {p: size for p, size in files.items() if ".sst" in p and not p.endswith(".meta") and size}
            if not ssts:
                raise RuntimeError("Seed did not materialize an SST on NFS")
            entry["seed_sst_files"] = ssts

            print(engine + ": open durable writer", flush=True)
            writer = launch("writer")

            def monitor(process, label):
                messages = queue.Queue()

                def drain():
                    with (folder / (label + ".stdout.log")).open("x") as output:
                        for line in process.stdout:
                            output.write(line)
                            output.flush()
                            messages.put(line.strip())
                        messages.put(None)

                reader = threading.Thread(target=drain, daemon=True)
                reader.start()
                return messages, reader

            def marker(messages, prefix):
                deadline = time.monotonic() + timeout
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("No " + prefix + " within the execution timeout")
                    line = messages.get(timeout=remaining)
                    if line is None:
                        raise RuntimeError("Writer exited before " + prefix)
                    if line.startswith(prefix + " "):
                        return int(line.split()[1])

            messages, reader = monitor(writer, "writer")
            pid = marker(messages, "READY")
            if os.getpgid(pid) != writer.pid:
                raise RuntimeError("Writer PID is outside the owned process group")
            writer.stdin.write("WRITE\n")
            writer.stdin.flush()
            if marker(messages, "ACK") != pid:
                raise RuntimeError("ACK came from a different PID")
            ack_observed = time.time_ns()
            os.kill(pid, signal.SIGKILL)
            kill_sent = time.time_ns()
            writer.wait(timeout=teardown)
            reader.join(timeout=teardown)
            save(folder / "kill.json", {"pid": pid, "signal": "SIGKILL", "ack_observed_unix_ns": ack_observed,
                                       "kill_sent_unix_ns": kill_sent, "wrapper_exit_code": writer.returncode,
                                       "flush_or_close_called_after_tail": False})
            if writer.returncode == 0:
                raise RuntimeError("SIGKILL unexpectedly produced a successful exit")
            syncs = [line for line in (folder / "writer.syscalls").read_text().splitlines()
                     if ("fdatasync(" in line or "fsync(" in line) and ".log>" in line and "= 0" in line]
            save(folder / "wal-syncs.json", {"successful_wal_syncs": len(syncs), "syscalls": syncs})
            if len(syncs) < 34:
                raise RuntimeError("Fewer WAL synchronization calls than sequential write requests")

            print(engine + ": recover after SIGKILL", flush=True)
            finish(launch("verify", "recover"), "recover")
            print(engine + ": verify clean reopen", flush=True)
            finish(launch("verify", "reopen"), "reopen")
            save(folder / "recovered-nfs-files.json", inventory(path))
            entry["single_writer_recovery"] = "passed"

            # Run this independent capability check last: an unexpected second opener can mutate
            # manifests even without user writes. Never use its resulting state for recovery claims.
            print(engine + ": check directory exclusion separately", flush=True)
            owner = launch("writer", "lock-owner")
            owner_messages, owner_reader = monitor(owner, "lock-owner")
            owner_pid = marker(owner_messages, "READY")
            if os.getpgid(owner_pid) != owner.pid:
                raise RuntimeError("Lock owner is outside the owned process group")
            try:
                finish(launch("lock"), "lock")
                rejected = [line for line in (folder / "lock.syscalls").read_text().splitlines()
                            if str(path / "LOCK") in line and ("flock(" in line or "fcntl(" in line)
                            and any(error in line for error in ["EAGAIN", "EWOULDBLOCK", "EACCES"])]
                if not rejected:
                    raise RuntimeError("Second opener rejected without independent locking-syscall evidence")
                entry["directory_exclusion"] = {"status": "passed", "syscalls": rejected}
                entry["status"] = "passed"
            except Exception as failure:
                entry["directory_exclusion"] = {"status": "failed", "error": str(failure)}
                entry["status"] = "limited"
            finally:
                os.kill(owner_pid, signal.SIGKILL)
                owner.wait(timeout=teardown)
                owner_reader.join(timeout=teardown)
            print(engine + ": " + entry["status"], flush=True)
        except Exception as failure:
            entry["status"] = "failed"
            entry["error"] = str(failure)
            print(engine + ": failed: " + str(failure), flush=True)
        finally:
            for process, errors in active:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=teardown)
                errors.close()
                if process.stdin:
                    process.stdin.close()
    statuses = {v["status"] for v in summary["backends"].values()}
    summary["status"] = "failed" if "failed" in statuses else "limited" if "limited" in statuses else "passed"
    save(run / "summary.json", summary)
    print(json.dumps(summary, indent=2), flush=True)
    return {"passed": 0, "limited": 2, "failed": 1}[summary["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
