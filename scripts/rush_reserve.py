#!/usr/bin/env python3
"""End-to-end check for the Batchsill rush reservation lane.

Mirrors the task scenario:
  * ordinary clients saturate the data listener connections and their seat
    share while a writer fault keeps groups from finishing;
  * a brand-new connection to the reserved rush listener is still accepted
    and its rush tickets commit after the real WAL sync;
  * ordinary traffic cannot use the rush entrance (tier gate) nor consume the
    rush seat reserve;
  * after the fault is released and the busy groups drain, ordinary clients
    are accepted and commit again.

Only the Python standard library is used. Pass the built binary as argv[1];
without an argument the script uses target/debug/batchsill next to the repo.
"""
import os
import queue
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

if len(sys.argv) > 1:
    BIN = str(Path(sys.argv[1]).resolve())
else:
    BIN = str(Path(__file__).resolve().parent.parent / "target" / "debug" / "batchsill")
DATA_SESS = 16
RUSH_SESS = 4
SEATS = 8
RUSH_SEATS = 2
ORD_CAP = SEATS - RUSH_SEATS  # 6

failures = []


def check(condition, message):
    print(f"{'PASS' if condition else 'FAIL'}  {message}", flush=True)
    if not condition:
        failures.append(message)


class Conn:
    def __init__(self, address, timeout=30.0):
        host, port = address
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile("r", encoding="ascii", newline="")

    def send(self, line):
        self.sock.sendall(line.encode("ascii") + b"\n")

    def line(self):
        row = self.reader.readline()
        if row == "":
            raise EOFError("server closed the connection")
        return row.rstrip("\r\n")

    def close(self):
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_addr(text):
    host, port = text.rsplit(":", 1)
    return host, int(port)


class StdoutPump:
    def __init__(self, proc):
        self.queue = queue.Queue()

        def pump():
            for line in proc.stdout:
                self.queue.put(line.rstrip("\r\n"))

        self.thread = threading.Thread(target=pump, daemon=True)
        self.thread.start()

    def wait_for(self, token, timeout=15.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                row = self.queue.get(timeout=0.5)
            except queue.Empty:
                continue
            fields = row.split("\t")
            if fields[0] == token:
                return fields
        raise RuntimeError(f"timed out waiting for {token} announcement")


def kv(row):
    return dict(part.split("=", 1) for part in row.split("\t")[1:] if "=" in part)


def main():
    if not Path(BIN).is_file():
        print(f"binary not found: {BIN}; run `cargo build --locked --offline` first", file=sys.stderr)
        return 2
    store = tempfile.mkdtemp(prefix="batchsill-rush-verify-")
    stderr_path = os.path.join(store, "server.stderr.log")
    stderr_file = open(stderr_path, "w")
    proc = subprocess.Popen(
        [
            BIN, "serve", os.path.join(store, "store"),
            "--data", "127.0.0.1:0",
            "--control", "127.0.0.1:0",
            "--rush-data", "127.0.0.1:0",
            "--data-sessions", str(DATA_SESS),
            "--control-sessions", "8",
            "--rush-sessions", str(RUSH_SESS),
            "--seats", str(SEATS),
            "--rush-seats", str(RUSH_SEATS),
            "--group-items", "128",
            "--ordinary-ms", "0",
            "--rush-ms", "0",
            "--idle-ms", "60000",
            "--faults",
        ],
        stdout=subprocess.PIPE,
        stderr=stderr_file,
        text=True,
        bufsize=1,
    )
    conns = []
    try:
        pump = StdoutPump(proc)
        listen = pump.wait_for("LISTEN")
        check(len(listen) == 4 and listen[0] == "LISTEN", f"stable LISTEN line: {listen}")
        data_addr = parse_addr(listen[1])
        control_addr = parse_addr(listen[2])
        print(f"  data={data_addr} control={control_addr}", flush=True)

        rush_ann = pump.wait_for("RUSH_LISTEN")
        check(rush_ann[0] == "RUSH_LISTEN" and int(rush_ann[2]) == RUSH_SESS,
              f"rush announcement carries its session limit: {rush_ann}")
        rush_addr = parse_addr(rush_ann[1])
        print(f"  rush={rush_addr} store={store}", flush=True)

        ctl = Conn(control_addr)
        conns.append(ctl)
        ctl.send("ARM\tbefore_sync\t30000")
        armed = ctl.line().split("\t")
        check(armed[0] == "ARMED" and armed[2] == "before_sync", f"fault armed: {armed}")
        gate_gen = armed[1]

        # --- Ordinary fleet fills its seat share on the data listener. ----
        ordinary = []
        for i in range(ORD_CAP):
            conn = Conn(data_addr)
            conns.append(conn)
            conn.send(f"SUBMIT\tdord-{i}\tordinary\tP:61:76")
            first = conn.line()
            check(first == f"QUEUED\tdord-{i}", f"ordinary {i} seated: {first}")
            ordinary.append(conn)
        time.sleep(0.4)  # let the worker select and stall the group at sync

        # One more ordinary ticket on a fresh data connection: the ordinary
        # share (6 of 8 seats) is full -> BUSY, without touching rush reserve.
        overflow = Conn(data_addr)
        conns.append(overflow)
        overflow.send("SUBMIT\tdord-over\tordinary\tP:61:76")
        reply = overflow.line()
        check(reply.startswith("ERR\tBUSY\t"), f"ordinary over its share gets BUSY: {reply}")
        overflow.close()
        conns.remove(overflow)
        time.sleep(0.2)

        # --- Fill the rest of the data connection permits with PINGs. -----
        idle = []
        for i in range(DATA_SESS - ORD_CAP):
            conn = Conn(data_addr, timeout=10)
            conns.append(conn)
            conn.send("PING")
            pong = conn.line()
            if pong != "PONG\t1":
                check(False, f"idle connection {i} PING failed: {pong}")
            idle.append(conn)
        check(len(ordinary) + len(idle) == DATA_SESS,
              f"data permits held: {len(ordinary)} submit + {len(idle)} idle")

        rejected = Conn(data_addr, timeout=10)
        conns.append(rejected)
        rejected.send("PING")
        reply = rejected.line()
        check(reply.startswith("ERR\tSESSION_LIMIT\t"),
              f"new data connection rejected while ordinary fleet saturates: {reply}")
        rejected.close()
        conns.remove(rejected)

        # --- Ordinary traffic cannot borrow the rush entrance. -----------
        spoof = Conn(rush_addr, timeout=10)
        conns.append(spoof)
        spoof.send("SUBMIT\tspoof-ord\tordinary\tP:61:76")
        reply = spoof.line()
        check(reply.startswith("ERR\tPORT\t"),
              f"ordinary tier on rush listener rejected: {reply}")
        spoof.close()
        conns.remove(spoof)
        time.sleep(0.3)

        # --- Genuine rush arrives on a NEW connection to the rush lane. ---
        rush = []
        for i in range(2):
            conn = Conn(rush_addr)
            conns.append(conn)
            conn.send(f"SUBMIT\trush-{i}\trush\tP:62:77")
            first = conn.line()
            check(first == f"QUEUED\trush-{i}", f"rush {i} accepted via new rush connection: {first}")
            rush.append(conn)

        rush_full = Conn(rush_addr, timeout=10)
        conns.append(rush_full)
        rush_full.send("SUBMIT\trush-2\trush\tP:62:77")
        reply = rush_full.line()
        check(reply.startswith("ERR\tBUSY\t"),
              f"rush beyond the hard seat ceiling gets BUSY: {reply}")
        rush_full.close()
        conns.remove(rush_full)
        time.sleep(0.2)

        probe = Conn(rush_addr, timeout=10)
        conns.append(probe)
        probe.send("PING")
        check(probe.line() == "PONG\t1", "rush listener still serves while data is saturated")
        probe.close()
        conns.remove(probe)

        # --- Accounting visible through STATUS on the control listener. --
        ctl.send("STATUS")
        status = kv(ctl.line())
        check(status.get("ord_capacity") == str(ORD_CAP),
              f"STATUS ordinary capacity={status.get('ord_capacity')}")
        check(status.get("rush_reserve") == str(RUSH_SEATS),
              f"STATUS rush reserve={status.get('rush_reserve')}")
        check(status.get("rush_addr") == f"{rush_addr[0]}:{rush_addr[1]}",
              f"STATUS advertises rush endpoint={status.get('rush_addr')}")
        check(status.get("rush_sessions") == str(RUSH_SESS),
              f"STATUS rush session limit={status.get('rush_sessions')}")
        check(status.get("ord_seated") == str(ORD_CAP),
              f"STATUS ordinary seated={status.get('ord_seated')}")
        check(status.get("rush_seated") == "2",
              f"STATUS rush seated={status.get('rush_seated')}")
        check(status.get("waiters") == str(SEATS),
              f"STATUS total waiters={status.get('waiters')}")

        # --- Release the writer gate; both tiers must reach disk. --------
        ctl.send(f"RELEASE\t{gate_gen}")
        released = ctl.line()
        check(released == f"RELEASED\t{gate_gen}", f"fault released: {released}")

        for i, conn in enumerate(ordinary):
            outcome = conn.line()
            check(
                outcome.startswith(f"COMMITTED\tdord-{i}\tordinary\t"),
                f"ordinary dord-{i} durable receipt: {outcome}",
            )
        for i, conn in enumerate(rush):
            outcome = conn.line()
            check(
                outcome.startswith(f"COMMITTED\trush-{i}\trush\t"),
                f"rush rush-{i} durable receipt: {outcome}",
            )

        # --- Tear down the saturated connections to free data permits. ---
        for conn in ordinary + idle + rush:
            conn.close()
        for conn in ordinary + idle + rush:
            if conn in conns:
                conns.remove(conn)
        time.sleep(0.6)

        # --- Ordinary admission resumes after the busy period. -----------
        after = Conn(data_addr)
        conns.append(after)
        after.send("SUBMIT\tdord-after\tordinary\tP:63:78")
        first = after.line()
        check(first == "QUEUED\tdord-after", f"post-drain ordinary queued: {first}")
        outcome = after.line()
        check(outcome.startswith("COMMITTED\tdord-after\tordinary\t"),
              f"post-drain ordinary committed on same writer: {outcome}")
        after.send("GET\tcurrent\t63")
        readback = after.line()
        check(readback.startswith("VALUE\t") and readback.endswith("\t78"),
              f"post-drain write is readable: {readback}")
        after.send("TICKET\trush-0")
        ticket_row = after.line()
        check(ticket_row.startswith("COMMITTED\trush-0\trush\t"),
              f"rush ticket receipt query after drain: {ticket_row}")
        after.close()
        conns.remove(after)

        # --- Metrics prove real fsync and per-tier accounting. -----------
        ctl.send("METRICS")
        metric_rows = []
        while True:
            row = ctl.line()
            metric_rows.append(row)
            if row == "END":
                break
        limit_row = next(r for r in metric_rows if r.startswith("LIMITS\t"))
        limits = kv(limit_row)
        check(limits.get("rush_seats") == str(RUSH_SEATS), f"METRICS limits: {limit_row}")
        disk_row = next(r for r in metric_rows if r.startswith("DISK\t"))
        disk = kv(disk_row)
        check(int(disk["syncs"]) >= 1 and int(disk["sync_errors"]) == 0,
              f"wal synced with no errors: {disk_row}")
        rush_tier = next(r for r in metric_rows if r.startswith("TIER\trush\t"))
        rush_counters = kv(rush_tier)
        check(int(rush_counters["accepted"]) >= 2 and int(rush_counters["committed"]) >= 2,
              f"rush tier counters: {rush_tier}")
        ord_tier = next(r for r in metric_rows if r.startswith("TIER\tordinary\t"))
        ord_counters = kv(ord_tier)
        check(int(ord_counters["committed"]) >= ORD_CAP + 1,
              f"ordinary tier counters: {ord_tier}")

    except Exception as exc:  # noqa: BLE001 - report any scenario failure
        check(False, f"scenario raised {type(exc).__name__}: {exc}")
    finally:
        for conn in list(conns):
            try:
                conn.close()
            except Exception:
                pass
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        stderr_file.close()
        if failures:
            print("\n--- server stderr (tail) ---", flush=True)
            try:
                with open(stderr_path, encoding="utf-8", errors="replace") as handle:
                    lines = handle.readlines()
                print("".join(lines[-40:]), flush=True)
            except OSError:
                pass
            print(f"\n{len(failures)} CHECK(S) FAILED", flush=True)
            return 1
        print("\nALL RUSH RESERVATION CHECKS PASSED", flush=True)
        return 0


if __name__ == "__main__":
    sys.exit(main())
