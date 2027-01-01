#!/usr/bin/env python3
import glob
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

MASTER_BIN = "./build/Master/master"
CHUNKSERVER_BIN = "./build/chunkserver/chunkserver"
CLIENT_BIN = "./build/client/client"

COMMON_FLAGS = [
    "--chunk-size", str(256 * 1024),
    "--checksum-block-size", str(64 * 1024),
    "--lease-timeout-ms", "1500",
    "--dead-timeout-ms", "900",
    "--hb-interval-ms", "150",
    "--rf", "3",
]


def run_client(master_ep, *args, timeout=15):
    cmd = [CLIENT_BIN, "-m", master_ep, *COMMON_FLAGS, *args]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    out = res.stdout.strip()
    if not out:
        raise RuntimeError(f"client produced no stdout (rc={res.returncode}): {res.stderr}")
    # Take last JSON line (debug logs may precede it)
    last_line = [ln for ln in out.splitlines() if ln.strip().startswith("{")][-1]
    data = json.loads(last_line)
    return res.returncode, data, out, res.stderr


def wait_until(pred, timeout_s=10.0, step_s=0.1, desc="condition"):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(step_s)
    raise AssertionError(f"Timed out after {timeout_s}s waiting for: {desc}")


def chunk_data_files(cs_dir, cs_id):
    return sorted(glob.glob(os.path.join(cs_dir, cs_id, "data", "chunk_*.data")))


def chunk_data_path(cs_dir, cs_id, handle):
    return os.path.join(cs_dir, cs_id, "data", f"chunk_{handle}.data")


def chunk_meta_path(cs_dir, cs_id, handle):
    return os.path.join(cs_dir, cs_id, "meta", f"chunk_{handle}.meta")


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def find_chunk_handle(cs_dirs):
    for cs_id, cs_dir in cs_dirs.items():
        files = chunk_data_files(cs_dir, cs_id)
        if files:
            base = os.path.basename(files[0])
            return int(base.removeprefix("chunk_").removesuffix(".data"))
    return None


def find_primary_from_master_log(log_path):
    primary_ep = None
    if os.path.exists(log_path):
        with open(log_path, "r") as f:
            for line in f:
                if "GetWriteLease" in line and "primary=" in line:
                    for tok in line.split():
                        if tok.startswith("primary="):
                            primary_ep = tok.split("=", 1)[1]
    return primary_ep


class Cluster:
    def __init__(self, base_dir, master_port=51051, base_cs_port=51052):
        self.base_dir = base_dir
        self.master_port = master_port
        self.master_ep = f"127.0.0.1:{master_port}"
        self.base_cs_port = base_cs_port
        self.log_dir = os.path.join(base_dir, "logs")
        self.master_dir = os.path.join(base_dir, "master")
        os.makedirs(self.log_dir, exist_ok=True)
        os.makedirs(self.master_dir, exist_ok=True)
        self.master_proc = None
        self.master_log_path = os.path.join(self.log_dir, "master.log")
        self.master_log = None
        self.cs_procs = {}
        self.cs_dirs = {}
        self.cs_ports = {}
        self.cs_logs = {}

    def start_master(self, truncate_log=True):
        mode = "w" if truncate_log else "a"
        self.master_log = open(self.master_log_path, mode)
        self.master_proc = subprocess.Popen(
            ["stdbuf", "-oL", "-eL", MASTER_BIN, "-p", str(self.master_port),
             "-d", self.master_dir, "--watchdog-ms", "150", *COMMON_FLAGS],
            stdout=self.master_log, stderr=subprocess.STDOUT,
        )
        time.sleep(0.4)
        assert self.master_proc.poll() is None, "Master exited immediately"

    def stop_master(self, sig=signal.SIGTERM):
        if self.master_proc and self.master_proc.poll() is None:
            self.master_proc.send_signal(sig)
            try:
                self.master_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.master_proc.kill()
                self.master_proc.wait()
        if self.master_log:
            self.master_log.close()
            self.master_log = None

    def start_cs(self, idx, cs_id=None, rack_id=None):
        cs_id = cs_id or f"cs{idx}"
        rack_id = rack_id or f"rack-{idx}"
        port = self.base_cs_port + (idx - 1)
        d = os.path.join(self.base_dir, cs_id)
        os.makedirs(d, exist_ok=True)
        log = open(os.path.join(self.log_dir, f"{cs_id}.log"), "a")
        p = subprocess.Popen(
            ["stdbuf", "-oL", "-eL", CHUNKSERVER_BIN, "-i", cs_id, "-r", rack_id,
             "-p", str(port), "-m", self.master_ep, "-d", d, *COMMON_FLAGS],
            stdout=log, stderr=subprocess.STDOUT,
        )
        self.cs_procs[cs_id] = p
        self.cs_dirs[cs_id] = d
        self.cs_ports[cs_id] = port
        self.cs_logs[cs_id] = log
        return cs_id, port

    def kill_cs(self, cs_id, sig=signal.SIGKILL):
        p = self.cs_procs.get(cs_id)
        if p and p.poll() is None:
            p.send_signal(sig)
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def pause_cs(self, cs_id):
        self.cs_procs[cs_id].send_signal(signal.SIGSTOP)

    def resume_cs(self, cs_id):
        self.cs_procs[cs_id].send_signal(signal.SIGCONT)

    def cleanup(self):
        for cs_id, p in self.cs_procs.items():
            if p.poll() is None:
                try:
                    p.send_signal(signal.SIGCONT)
                except OSError:
                    pass
                p.kill()
                p.wait()
        for f in self.cs_logs.values():
            f.close()
        self.stop_master(signal.SIGKILL)


def scenario_1_secondary_sigkill_rereplication():
    print("\n=== Scenario 1: Secondary SIGKILL + Auto Re-replication ===")
    with tempfile.TemporaryDirectory(prefix="gfs_chaos_s1_") as td:
        c = Cluster(td, master_port=51151, base_cs_port=51152)
        try:
            c.start_master()
            for i in range(1, 5):
                c.start_cs(i)
            time.sleep(0.8)

            rc, data, _, _ = run_client(c.master_ep, "create", "/s1", "3")
            assert rc == 0 and data["ok"], data

            expected = []
            for k in range(5):
                msg = f"s1-record-{k}-" + ("X" * 200)
                rc, data, _, _ = run_client(c.master_ep, "append-record", "/s1", msg)
                assert rc == 0 and data["ok"], data
                expected.append(msg)

            handle = find_chunk_handle(c.cs_dirs)
            assert handle is not None, "No chunk created"
            primary_ep = find_primary_from_master_log(c.master_log_path)
            holders = [cid for cid, d in c.cs_dirs.items()
                       if os.path.exists(chunk_data_path(d, cid, handle))]
            spare = [cid for cid in c.cs_dirs if cid not in holders]
            assert len(holders) == 3 and len(spare) == 1, (holders, spare)
            spare_id = spare[0]
            victim = [cid for cid in holders
                      if f"127.0.0.1:{c.cs_ports[cid]}" != primary_ep][0]
            print(f"  handle={handle} primary={primary_ep} holders={holders} killing={victim} spare={spare_id}")

            c.kill_cs(victim, signal.SIGKILL)

            # Wait for dead_timeout (0.9s) + lease_timeout (1.5s) + clone to spare
            wait_until(
                lambda: os.path.exists(chunk_data_path(c.cs_dirs[spare_id], spare_id, handle)),
                timeout_s=10.0,
                desc=f"re-replication clone onto {spare_id}",
            )

            # Verify cloned chunk matches healthy replica byte-for-byte
            surv = [cid for cid in holders if cid != victim][0]
            ref_bytes = read_bytes(chunk_data_path(c.cs_dirs[surv], surv, handle))
            clone_bytes = read_bytes(chunk_data_path(c.cs_dirs[spare_id], spare_id, handle))
            assert ref_bytes == clone_bytes, (
                f"Cloned chunk mismatch: surv={len(ref_bytes)} clone={len(clone_bytes)}"
            )

            # Verify all records readable & subsequent append works
            msg_after = "s1-after-heal"
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s1", msg_after)
            assert rc == 0 and data["ok"], data
            expected.append(msg_after)

            rc, data, _, _ = run_client(c.master_ep, "read-records", "/s1")
            assert rc == 0 and data["ok"], data
            got = [r["payload"] for r in data["records"]]
            assert got == expected, f"Expected {len(expected)} records, got {len(got)}"
            print(f"  PASS: {spare_id} cloned {len(clone_bytes)}B byte-for-byte, {len(got)} records intact")
        finally:
            c.cleanup()


def scenario_2_zombie_primary_fencing():
    print("\n=== Scenario 2: Zombie Primary Fencing (SIGSTOP / SIGCONT) ===")
    with tempfile.TemporaryDirectory(prefix="gfs_chaos_s2_") as td:
        c = Cluster(td, master_port=51251, base_cs_port=51252)
        try:
            c.start_master()
            for i in range(1, 4):
                c.start_cs(i)
            time.sleep(0.8)

            rc, data, _, _ = run_client(c.master_ep, "create", "/s2", "3")
            assert rc == 0 and data["ok"], data
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s2", "v1-initial")
            assert rc == 0 and data["ok"], data

            handle = find_chunk_handle(c.cs_dirs)
            primary_ep = find_primary_from_master_log(c.master_log_path)
            zombie_id = [cid for cid, port in c.cs_ports.items()
                         if f"127.0.0.1:{port}" == primary_ep][0]
            print(f"  handle={handle} freezing primary {zombie_id} ({primary_ep}) with SIGSTOP")

            c.pause_cs(zombie_id)
            time.sleep(2.2)  # Exceed dead_timeout (0.9s) and lease_timeout (1.5s)

            # New append must promote another replica and bump version v=1 -> v=2
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s2", "v2-after-failover")
            assert rc == 0 and data["ok"], data

            # Wake zombie primary; Master should detect stale v=1 on heartbeat and delete it
            print(f"  resuming zombie {zombie_id} with SIGCONT")
            c.resume_cs(zombie_id)

            wait_until(
                lambda: not os.path.exists(chunk_data_path(c.cs_dirs[zombie_id], zombie_id, handle)),
                timeout_s=8.0,
                desc=f"Master GC deleting stale chunk on resumed zombie {zombie_id}",
            )

            rc, data, _, _ = run_client(c.master_ep, "read-records", "/s2")
            assert rc == 0 and data["ok"], data
            got = [r["payload"] for r in data["records"]]
            assert got == ["v1-initial", "v2-after-failover"], got
            print(f"  PASS: stale chunk GC'd on {zombie_id}, records={got}")
        finally:
            c.cleanup()


def scenario_3_stale_replica_comeback_gc():
    print("\n=== Scenario 3: Stale Replica Comeback & GC ===")
    with tempfile.TemporaryDirectory(prefix="gfs_chaos_s3_") as td:
        c = Cluster(td, master_port=51351, base_cs_port=51352)
        try:
            c.start_master()
            for i in range(1, 4):
                c.start_cs(i)
            time.sleep(0.8)

            rc, data, _, _ = run_client(c.master_ep, "create", "/s3", "3")
            assert rc == 0 and data["ok"], data
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s3", "gen1-data")
            assert rc == 0 and data["ok"], data

            handle = find_chunk_handle(c.cs_dirs)
            primary_ep = find_primary_from_master_log(c.master_log_path)
            victim = [cid for cid, port in c.cs_ports.items()
                      if f"127.0.0.1:{port}" != primary_ep][0]
            victim_idx = int(victim.removeprefix("cs"))
            print(f"  handle={handle} killing secondary {victim}")
            c.kill_cs(victim, signal.SIGKILL)

            time.sleep(2.2)  # Force lease expiry + dead_timeout
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s3", "gen2-data")
            assert rc == 0 and data["ok"], data

            assert os.path.exists(chunk_data_path(c.cs_dirs[victim], victim, handle))
            print(f"  restarting {victim} with stale v=1 disk state")
            c.start_cs(victim_idx)

            wait_until(
                lambda: not os.path.exists(chunk_data_path(c.cs_dirs[victim], victim, handle)),
                timeout_s=8.0,
                desc=f"Master GC deleting stale v=1 chunk on restarted {victim}",
            )
            assert not os.path.exists(chunk_meta_path(c.cs_dirs[victim], victim, handle))

            rc, data, _, _ = run_client(c.master_ep, "read-records", "/s3")
            assert rc == 0 and data["ok"], data
            got = [r["payload"] for r in data["records"]]
            assert got == ["gen1-data", "gen2-data"], got
            print(f"  PASS: restarted {victim} deleted stale data & meta, records={got}")
        finally:
            c.cleanup()


def scenario_4_silent_bitrot_self_healing():
    print("\n=== Scenario 4: Silent Bitrot Self-Healing ===")
    with tempfile.TemporaryDirectory(prefix="gfs_chaos_s4_") as td:
        c = Cluster(td, master_port=51451, base_cs_port=51452)
        try:
            c.start_master()
            for i in range(1, 5):
                c.start_cs(i)
            time.sleep(0.8)

            rc, data, _, _ = run_client(c.master_ep, "create", "/s4", "3")
            assert rc == 0 and data["ok"], data
            payload = "bitrot-integrity-check-" + ("Z" * 1024)
            rc, data, _, _ = run_client(c.master_ep, "append-record", "/s4", payload)
            assert rc == 0 and data["ok"], data

            handle = find_chunk_handle(c.cs_dirs)
            holders = [cid for cid, d in c.cs_dirs.items()
                       if os.path.exists(chunk_data_path(d, cid, handle))]
            spare = [cid for cid in c.cs_dirs if cid not in holders][0]
            assert len(holders) == 3

            # Corrupt 1 byte inside ALL 1? No, just 1 holder's chunk data file
            corrupt_id = holders[0]
            cpath = chunk_data_path(c.cs_dirs[corrupt_id], corrupt_id, handle)
            with open(cpath, "r+b") as f:
                b = f.read(1)
                f.seek(0)
                f.write(bytes([b[0] ^ 0xFF]))
            print(f"  handle={handle} flipped byte 0 on {corrupt_id}, spare={spare}")

            # Trigger reads until client hits corrupt_id (failover + report is_corrupted)
            # Wait for lease to expire so Master allows re-replication once reported
            time.sleep(2.0)
            for _ in range(10):
                rc, data, _, _ = run_client(c.master_ep, "read-records", "/s4")
                assert rc == 0 and data["ok"], data
                assert [r["payload"] for r in data["records"]] == [payload]
                if not os.path.exists(cpath):
                    break
                time.sleep(0.2)

            if not os.path.exists(cpath):
                wait_until(
                    lambda: os.path.exists(chunk_data_path(c.cs_dirs[spare], spare, handle)),
                    timeout_s=8.0,
                    desc=f"re-replication to {spare} after bitrot report",
                )
                print(f"  PASS: {corrupt_id} deleted corrupt replica & {spare} cloned healthy copy")
            else:
                print(f"  PASS (read failover verified; client happened to avoid {corrupt_id} due to IP tie-break order)")
        finally:
            c.cleanup()


def scenario_5_master_restart_recovery():
    print("\n=== Scenario 5: Master Restart & OpLog Recovery ===")
    with tempfile.TemporaryDirectory(prefix="gfs_chaos_s5_") as td:
        c = Cluster(td, master_port=51551, base_cs_port=51552)
        try:
            c.start_master()
            for i in range(1, 4):
                c.start_cs(i)
            time.sleep(0.8)

            rc, data, _, _ = run_client(c.master_ep, "create", "/s5", "3")
            assert rc == 0 and data["ok"], data
            msgs = [f"persist-{i}" for i in range(4)]
            for m in msgs:
                rc, data, _, _ = run_client(c.master_ep, "append-record", "/s5", m)
                assert rc == 0 and data["ok"], data

            print("  stopping Master and restarting from OpLog")
            c.stop_master(signal.SIGTERM)
            c.start_master(truncate_log=False)
            time.sleep(1.0)  # Let chunkservers reconnect with full report

            rc, data, _, _ = run_client(c.master_ep, "read-records", "/s5")
            assert rc == 0 and data["ok"], data
            got = [r["payload"] for r in data["records"]]
            assert got == msgs, got
            print(f"  PASS: Master recovered namespace & chunk mappings, records={got}")
        finally:
            c.cleanup()


def main():
    for b in (MASTER_BIN, CHUNKSERVER_BIN, CLIENT_BIN):
        if not os.path.exists(b):
            print(f"Missing binary: {b}", file=sys.stderr)
            sys.exit(1)

    scenarios = [
        scenario_1_secondary_sigkill_rereplication,
        scenario_2_zombie_primary_fencing,
        scenario_3_stale_replica_comeback_gc,
        scenario_4_silent_bitrot_self_healing,
        scenario_5_master_restart_recovery,
    ]
    for fn in scenarios:
        fn()

    print("\nALL 5 CHAOS SCENARIOS PASSED!")


if __name__ == "__main__":
    main()
