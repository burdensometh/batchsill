# Batchsill

Batchsill is a local key-value transaction service with ticketed ordinary and rush commits. It groups accepted transactions into checksummed frames in one journal and synchronizes each complete frame with `File::sync_all`. A separate published catalog provides reads while the writer is in I/O.

## Run locally on Linux

Use Rust 1.89 or later. Cargo requires no external crates.

```sh
cargo build --locked --offline
target/debug/batchsill serve ./var/example --data 127.0.0.1:7410 --control 127.0.0.1:7411
```

In another shell, submit one multi-key transaction and check its receipt. Keys and values on the protocol are hexadecimal byte strings.

```sh
BIN=target/debug/batchsill
$BIN call 127.0.0.1:7410 SUBMIT ref-1 ordinary P:61:7631 P:62:7632
$BIN call 127.0.0.1:7410 SUBMIT ref-2 rush D:62 P:63:7633
$BIN call 127.0.0.1:7410 TICKET ref-1
$BIN call 127.0.0.1:7410 GET current 63
printf 'PIN\nPAGE\tpinned\t-\t-\t-\t8\nUNPIN\nQUIT\n' |
    $BIN session 127.0.0.1:7410
```

Run independent clients with distinct run identifiers. Each process can maintain several persistent writing connections. The output includes per-tier end-to-end latency, verified read-back samples and receipt group distribution. `METRICS` reports dispatch and sync measurements from the service, and `GROUPS` includes physical offsets and the policy revision used at group selection.

```sh
$BIN load 127.0.0.1:7410 phase-a --workers 8 --per-worker 18 --rush-every 5 --trace > client-a.tsv &
client_a=$!
$BIN load 127.0.0.1:7410 phase-b --workers 6 --per-worker 18 --rush-every 3 --trace > client-b.tsv &
client_b=$!
$BIN watch 127.0.0.1:7411 --samples 5 --interval-ms 200 --after 0
wait "$client_a"
wait "$client_b"
$BIN call 127.0.0.1:7411 METRICS
```

For later offline comparison, capture a stable view while the service is live. Snapshots record materialized rows and version coordinates, and the comparison streams ordered rows.

```sh
$BIN snapshot 127.0.0.1:7410 before.tsv --page-size 10
$BIN call 127.0.0.1:7410 SUBMIT ref-3 rush P:61:7639
$BIN snapshot 127.0.0.1:7410 after.tsv --page-size 10
$BIN diff before.tsv after.tsv
```

After stopping the service, inspect the actual WAL or compare its committed tickets to recorded client traces. Offline tools take a shared directory lock and refuse an active writer.

```sh
$BIN inspect ./var/example --from 1 --through 3 --values
$BIN audit ./var/example --receipts client-a.tsv --receipts client-b.tsv --details
```

Use `--strict` on the audit when the input trace covers all successful submissions in the audited range. A WAL ticket without a corresponding observed receipt is counted as unobserved. A recorded success absent from the WAL or tied to different coordinates is an error in either mode.

## Commit and recovery contract

- `QUEUED` means the service reserved a request seat. Only an eventual `COMMITTED` or `REPLAY` row confirms a transaction. Each row includes the ticket, original tier, transaction sequence, group number and group watermark.
- Admission orders distinct transactions FIFO. The group chooses a prefix subject to the item and encoded-byte caps. A rush request inside that prefix can shorten the wait to seal the group. Windows bound coalescing while the writer is free. An already active group and surrounding storage latency may delay later groups. A duplicate in flight follows its original transaction and shares the original tier and result. Same-ticket retries must submit the original ordered mutation list.
- A full group publishes atomically after file synchronization. A current read returns its own view watermark, and a pinned view remains fixed for the lifetime of the pin. Subsequent writes may become visible before a particular client receives its reply.
- If a client loses the connection or receives `UNKNOWN`, it can query `TICKET` after the service has reopened or recovered. A filled frame that reached storage before acknowledgement may be recovered. If the same ticket is absent after a healthy reopen, retrying with the original mutations submits it anew. A missing receipt in a trace does not by itself determine persistence.
- A journal write or `sync_all` failure stops only the commit worker. The process, listeners and open connections stay up: `STATUS` reports `mode=failed`, new `SUBMIT` calls receive `CLOSED`, while current and pinned reads and `TICKET` queries keep serving the last published view. Tickets in the failed frame receive `UNKNOWN`; tickets still queued receive `ABORTED` and never touched storage.
- The operator restores writing without a process restart by sending `RECOVER` on the control listener. The same process re-scans the journal on its open descriptor, truncates and syncs any incomplete trailing frame, re-publishes complete frames that survived, then restarts a commit worker on the same writer lock. `RECOVERED` reports the retained coordinates and discarded tail, and `CAUSE` the original failure. Pins held across the failure remain fixed. Recovery while healthy is rejected.
- After recovery, verify an `UNKNOWN` ticket with `TICKET`: a surviving complete frame returns its stored receipt and a same-mutation resubmission returns `REPLAY`. An `UNKNOWN` ticket whose frame was discarded and every `ABORTED` ticket are absent, so a resubmission commits as a new transaction. Tickets committed after recovery are found by `TICKET` and survive a subsequent full reopen.
- A full reopen scans the journal and ignores only an incomplete last frame, truncating and synchronizing the retained portion. A complete frame with bad checksum, invalid fields, repeated ticket, or broken sequence is rejected. The full retained WAL is synchronized before the recovered catalog is served. Process kills exercise file-level observability and process recovery. Device power-loss behavior depends on the filesystem and storage.
- One process may own a store at a time. Use a local filesystem supporting locks and directory synchronization. Bounded admission and page sizes protect each operation. WAL history and the in-memory ticket catalog grow with accepted distinct writes.

## Local control and tests

The TCP listeners accept only loopback addresses. Use a dedicated local namespace for controls. `SET_POLICY` takes the current generation and changes subsequent selections. Metrics are process-local and reset on reopen. Stages, recovered tails and policy fields are described in [Protocol](docs/protocol.md). Fault controls require `--faults`. The `before_write`, `partial`, `before_sync` and `after_sync` gates pause a selected group, allowing the operator to observe the old read view and release the group or stop the synthetic service. The `fail_write` and `fail_sync` gates instead make the next group fail immediately so the degraded read and `RECOVER` path can be exercised end to end.

```sh
cargo test --locked --offline --all-targets
python3 scripts/smoke.py target/debug/batchsill
```
