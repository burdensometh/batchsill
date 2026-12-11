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
            first = call(data, "SUBMIT", "smoke-one", "ordinary", "P:41:7171", "P:80:")
            committed = first.splitlines()[-1]
            assert committed.startswith("COMMITTED\tsmoke-one\tordinary\t1\t1\t1\t"), first
            digest = committed.rsplit("\t", 1)[1]
            assert len(digest) == 16 and int(digest, 16) >= 0, committed
            left = root / "before.snapshot"
            right = root / "after.snapshot"
            assert run("snapshot", data, left, "--page-size", 1).startswith("EXPORTED\t2\t1\t1")
            log = concurrent_load(data)
            assert call(data, "TICKET", "smoke-one") == committed
            assert call(data, "GET", "current", "41").endswith("\t1\t7171")
            assert run("snapshot", data, right, "--page-size", 2).startswith("EXPORTED\t98\t")
            assert "changes=96" in run("diff", left, right, "--limit", 3)
            receipts = root / "receipts.tsv"
            receipts.write_text(first + "\n" + log, encoding="utf-8")
        finally:
            service.terminate()
            service.communicate(timeout=5)
        observed = run("audit", store, "--receipts", receipts, "--strict")
        assert "\tconfirmed=97\tunobserved=0\tinvalid=0\tmissing=0\t" in observed, observed
        assert "\tunverified=0" in observed, observed
        legacy = root / "legacy.tsv"
        legacy.write_text("COMMITTED\tsmoke-one\tordinary\t1\t1\t1\n", encoding="utf-8")
        legacy_observed = run("audit", store, "--receipts", legacy)
        assert "\tconfirmed=1\t" in legacy_observed, legacy_observed
        assert "\tunverified=1" in legacy_observed, legacy_observed
        forged = root / "forged.tsv"
        fields = committed.split("\t")
        fields[-1] = "0" * 16 if fields[-1] != "0" * 16 else "1" * 16
        forged.write_text("\t".join(fields) + "\n", encoding="utf-8")
        try:
            run("audit", store, "--receipts", forged)
        except subprocess.CalledProcessError as error:
            assert "\tinvalid=1\t" in error.output, error.output
        else:
            raise AssertionError("audit accepted a receipt with a forged content digest")
        report = run("inspect", store, "--summary")
        assert "watermark=97" in report and "tail=clean" in report, report
        print(observed.strip())
        print(report.strip())


if __name__ == "__main__":
    main()
