# Local service protocol

Send a newline-terminated ASCII request with tab-separated fields. The listener recognizes a trailing CR before LF. Mutations use hexadecimal keys and values, including zero-length values. In the following table, the command words are uppercase. Names shown as parameters stand for literal fields.

| Request | Response |
| --- | --- |
| `PING` | `PONG 1` |
| `SUBMIT ticket tier P:key:value D:key ...` | Optional `QUEUED ticket`, then `COMMITTED ticket original-tier sequence group watermark`, `REPLAY` with the same fields, or an error |
| `TICKET ticket` | `COMMITTED` with stored receipt fields, or `TICKET pending`, `TICKET absent` or `TICKET indeterminate` |
| `GET current|pinned key` | `VALUE watermark sequence value` or `MISSING watermark` |
| `PIN` | `PINNED watermark group` |
| `PAGE current|pinned lower upper after limit` | `PAGE watermark count after`, ordered `ENTRY key sequence value` rows, then `END` |
| `UNPIN` | `UNPINNED` |
| `STATUS` | Service PID, process uptime, published watermark, last synchronized watermark, stage, queue occupancy and policy generation, plus `cutoff_waiting`, `cutoff_completed`, `cutoff_failed` and `cutoff_last=id:state` |
| `METRICS` | Process limits, counters and microsecond histograms, then `END` |
| `GROUPS after limit` | Recently published group metrics with file offsets, then `END` |
| `RECOVERY` | Recovery groups, watermark, last complete end offset and discarded tail bytes at startup |
| `POLICY` | Current generation, waiting windows, and group caps |
| `SET_POLICY expected ordinary-ms rush-ms items bytes` | New policy generation and values, or revision conflict |
| `CUTOFF` | Creates a write cutoff and blocks until it is terminal: `CUTOFF id state watermark group covered detail` with `state` `completed` (or `failed`; `detail` carries the diagnostic) |
| `CUTOFF_BEGIN` | Creates a cutoff and replies immediately with its current `CUTOFF` row, usually `waiting` |
| `CUTOFF id` | One `CUTOFF` row for the id, or `ERR CUTOFF unknown cutoff id` |
| `CUTOFFS [limit]` | `CUTOFFS count=n`, recent `CUTOFF` rows in creation order, then `END` (limit 1–128, default 32) |
| `FAULT` | Fault gate state |
| `ARM before_write|before_sync|after_sync hold-ms` | `ARMED generation phase` |
| `ARM partial prefix-bytes hold-ms` | Same result. The prefix stays strictly inside the selected encoded frame |
| `RELEASE generation` | Releases that gate or clears it if still armed |
| `QUIT` | `BYE` |

The wire also uses tabs in reply rows. All errors begin with `ERR`, a code, and one diagnostic. If a framed submission fails before any group begins, the worker uses `ABORTED` for requests still waiting in the queue. For the active group, I/O failure returns `UNKNOWN` and closes writer admission. Already-published reads and receipt queries continue.

The two listeners have independent session limits. `SUBMIT` uses the data listener. Mutating controls use the control listener. The APIs accept multiple complete request lines in one TCP session. Each response is completed before the next request in that same connection is handled.

Tickets are 1–64 ASCII letters, digits, dots, dashes or underscores. A proposal has 1–32 operations, each with a distinct 1–256 byte key. Values are at most 16 KiB. The serialized proposal limit is 64 KiB. A page limit is 1–32. Its lower bound is inclusive, its upper bound and continuation exclusive. Use a single dash for any absent bound or continuation. Live pagination may encounter newer state between pages. Pin a view and use the returned continuation on that session when a stable enumeration is needed.

The `GROUPS` diagnostic keeps the last 128 locally published groups. Its cursor is a group number, and a reported `window_gap=1` means earlier samples are missing. Historical transaction facts and offsets are available from the WAL once the store has been closed.

## Write cutoffs for backup

A write cutoff is an operator-created consistency point used before copying the store. Each distinct accepted transaction receives a process-local acceptance sequence in FIFO order. Taking a cutoff records the current acceptance boundary and installs a barrier in the selection stream; the barrier marks exactly the transactions already accepted at that instant (including a group currently being written).

- The cutoff is `waiting` while any boundary transaction has not yet completed. Whenever a waiting cutoff exists, the worker seals the fitting prefix immediately when the disk is free instead of waiting for the ordinary/rush coalescing windows; the usual item and encoded-byte caps still split a large boundary into several promptly flushed groups.
- The cutoff becomes `completed` only after every covered group has passed `File::sync_all` **and** the catalog has published it, so all covered transactions are both on disk and visible to readers. The row reports the final published `watermark` and `group`, and `covered` is the number of distinct transactions the point waited for.
- Requests accepted after the boundary keep being admitted normally and queue behind the barrier. They are not part of the cutoff wait, may share a later group among themselves or with a later cutoff, and never delay the first cutoff.
- A cutoff taken on an empty store (or after every accepted transaction is already published) is born `completed` with `watermark=0`, `group=0`, `covered=0`; it installs no barrier and writes no frame and performs no extra sync.
- If the writer fails while a cutoff is waiting (a frame write or sync error), the worker closes admission and every waiting cutoff becomes `failed` with the storage diagnostic in the row's last field; already-published reads and receipt queries keep working. A cutoff created after the writer has failed is immediately `failed`.
- Cutoff records are process-local operational state (the same lifetime as fault gates and metrics); the WAL itself is the durable artifact and recovery is unchanged. The `CUTOFF` command blocks on the boundary until a terminal state and returns the same seven-field row as the queries; `CUTOFF_BEGIN` returns at once for polling, `CUTOFF id` queries one point and `CUTOFFS` lists the most recent 128. `STATUS` carries the aggregate counters and the latest point. The `CUTOFF`, `CUTOFF_BEGIN`, `CUTOFF id` and `CUTOFFS` commands are accepted on both listeners; the `BARRIER`, `CHECKPOINT` and `DRAIN` words are aliases for `CUTOFF` (a numeric field queries an id, `begin` creates immediately).

The command-line client wraps the poll flow as `batchsill cutoff ADDRESS [--timeout-ms N] [--poll-ms N]` (prints the initial and terminal rows, exits non-zero on `failed` or timeout) and `batchsill cutoffs ADDRESS [--limit N]`. A backup script can therefore run `batchsill cutoff 127.0.0.1:7411` against the control listener and copy the store directory only after it exits successfully.
