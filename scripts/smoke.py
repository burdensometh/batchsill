"""Public multi-process smoke test for the ordinary Batchsill workflow."""
from pathlib import Path
import select
import subprocess
import sys
import tempfile


BIN = str(Path(sys.argv[1]).resolve())


def run(*args):
    return subprocess.check_output([BIN, *map(str, args)], text=True, timeout=15)


def call(port, *parts):
    return run("call", port, *parts).strip()


def concurrent_load(port):
    processes = []
    logs = []
    try:
        for prefix, rush in (("check-a", "3"), ("check-b", "4")):
            args = [BIN, "load", port, prefix, "--workers", "6", "--per-worker", "8",
                    "--rush-every", rush, "--verify-every", "2", "--trace"]
            processes.append(subprocess.Popen(args, stdout=subprocess.PIPE, text=True))
        assert processes[0].pid != processes[1].pid
        for process in processes:
            log, _ = process.communicate(timeout=15)
            assert process.returncode == 0, log
            assert "requested=48\tobserved=48" in log, log
            logs.append(log)
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)
    return "".join(logs)


def main():
    with tempfile.TemporaryDirectory(prefix="batchsill-smoke-") as directory:
        root = Path(directory)
        store = root / "store"
        service = subprocess.Popen(
            [BIN, "serve", str(store), "--data", "127.0.0.1:0", "--control", "127.0.0.1:0",
             "--group-items", "4", "--ordinary-ms", "140", "--rush-ms", "12"],
            stdout=subprocess.PIPE, text=True,
        )
        try:
            assert select.select([service.stdout], [], [], 8)[0], "service did not announce listeners"
            row = service.stdout.readline().strip().split("\t")
            assert row[0] == "LISTEN", row
            data, control, pid = row[1:]
            assert call(data, "PING") == "PONG\t1"
            assert f"pid={pid}" in call(control, "STATUS")
            empty_cut = call(control, "CUTOFF")
            assert empty_cut == "CUTOFF\t1\tcompleted\t0\t0\t0\t-", empty_cut
            first = call(data, "SUBMIT", "smoke-one", "ordinary", "P:41:7171", "P:80:")
            assert first.endswith("COMMITTED\tsmoke-one\tordinary\t1\t1\t1"), first
            left = root / "before.snapshot"
            right = root / "after.snapshot"
            assert run("snapshot", data, left, "--page-size", 1).startswith("EXPORTED\t2\t1\t1")
            log = concurrent_load(data)
            assert "COMMITTED\tsmoke-one\tordinary\t1\t1\t1" == call(data, "TICKET", "smoke-one")
            assert call(data, "GET", "current", "41").endswith("\t1\t7171")
            full_cut = call(control, "CUTOFF")
            cut_fields = full_cut.split("\t")
            assert cut_fields[:4] == ["CUTOFF", "2", "completed", "97"], full_cut
            assert cut_fields[5] == "0", full_cut
            history = call(control, "CUTOFFS", "10")
            assert history.startswith("CUTOFFS\tcount=2\n") and history.endswith("END"), history
            assert "CUTOFF\t1\tcompleted\t0\t0\t0\t-" in history
            status = call(control, "STATUS")
            assert "cutoff_waiting=0" in status and "cutoff_completed=2" in status and "cutoff_last=2:completed" in status
            cli_cut = run("cutoff", control, "--timeout-ms", "5000")
            assert "CUTOFF\t3\tcompleted\t97\t" in cli_cut, cli_cut
            assert "CUTOFFS\tcount=3" in run("cutoffs", control, "--limit", "10")
            assert run("snapshot", data, right, "--page-size", 2).startswith("EXPORTED\t98\t")
            assert "changes=96" in run("diff", left, right, "--limit", 3)
            receipts = root / "receipts.tsv"
            receipts.write_text(first + "\n" + log, encoding="utf-8")
        finally:
            service.terminate()
            service.communicate(timeout=5)
        observed = run("audit", store, "--receipts", receipts, "--strict")
        assert "\tconfirmed=97\tunobserved=0\tinvalid=0\tmissing=0\t" in observed, observed
        report = run("inspect", store, "--summary")
        assert "watermark=97" in report and "tail=clean" in report, report
        print(observed.strip())
        print(report.strip())


if __name__ == "__main__":
    main()
