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
| `STATUS` | Service PID, process uptime, published watermark, last synchronized watermark, stage, queue occupancy and policy generation |
| `METRICS` | Process limits, counters and microsecond histograms, then `END` |
| `GROUPS after limit` | Recently published group metrics with file offsets, then `END` |
| `RECOVERY` | Recovery groups, watermark, last complete end offset and discarded tail bytes at startup |
| `POLICY` | Current generation, waiting windows, and group caps |
| `SET_POLICY expected ordinary-ms rush-ms items bytes` | New policy generation and values, or revision conflict |
| `FAULT` | Fault gate state |
| `ARM before_write|before_sync|after_sync hold-ms` | `ARMED generation phase` |
| `ARM partial prefix-bytes hold-ms` | Same result. The prefix stays strictly inside the selected encoded frame |
| `ARM fail_write|fail_sync [hold-ms]` | The next group fails at the write or synchronization point. The hold field is optional (defaults to zero) because no pause is taken |
| `RELEASE generation` | Releases that gate or clears it if still armed |
| `RECOVER` | In-process recovery after a writer failure; see below |
| `QUIT` | `BYE` |

The wire also uses tabs in reply rows. All errors begin with `ERR`, a code, and one diagnostic. If a framed submission fails before any group begins, the worker uses `ABORTED` for requests still waiting in the queue. For the active group, I/O failure returns `UNKNOWN` and closes writer admission. Already-published reads and receipt queries continue.

### In-process recovery

When a write or synchronization call fails, the commit worker stops and writer admission closes while the process, both listeners and every connected session stay up. `STATUS` reports `mode=failed`, `SUBMIT` returns `CLOSED`, and reads (`GET`, `PAGE`), pinned snapshots and `TICKET` keep serving the last published view. The active group's tickets return `UNKNOWN`: their frame bytes may already be on storage. Tickets still waiting in the queue return `ABORTED` and never reached a frame.

An operator issues `RECOVER` on the control listener. On the same process, file descriptor and writer lock, the service re-scans the journal, truncates and syncs away any incomplete trailing frame, re-publishes complete frames that reached storage before the failed acknowledgement, clears the fatal state and starts a new commit worker. The reply is `RECOVERED` with the retained group, watermark, end and scanned offsets and the discarded tail kind and size, followed by a `CAUSE` row carrying the original failure text. `RECOVER` while the writer is healthy, or twice without a new failure, returns an `ERR RECOVER` row. Read views, including pins held across the failure, are unchanged by recovery.

After recovery the ticket classes resolve as follows. An `UNKNOWN` ticket whose complete frame survived is verifiable through `TICKET`; resubmitting it with the original mutation list returns `REPLAY` with the original receipt coordinates. An `UNKNOWN` ticket whose frame was discarded, or any `ABORTED` ticket, is absent and a resubmission with the original mutations commits as a new transaction. Tickets committed after recovery are durable and remain verifiable through `TICKET` and after a later full process reopen.

The two listeners have independent session limits. `SUBMIT` uses the data listener. Mutating controls use the control listener. The APIs accept multiple complete request lines in one TCP session. Each response is completed before the next request in that same connection is handled.

Tickets are 1–64 ASCII letters, digits, dots, dashes or underscores. A proposal has 1–32 operations, each with a distinct 1–256 byte key. Values are at most 16 KiB. The serialized proposal limit is 64 KiB. A page limit is 1–32. Its lower bound is inclusive, its upper bound and continuation exclusive. Use a single dash for any absent bound or continuation. Live pagination may encounter newer state between pages. Pin a view and use the returned continuation on that session when a stable enumeration is needed.

The `GROUPS` diagnostic keeps the last 128 locally published groups. Its cursor is a group number, and a reported `window_gap=1` means earlier samples are missing. Historical transaction facts and offsets are available from the WAL once the store has been closed.
