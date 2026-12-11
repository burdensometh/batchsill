# Local service protocol

Send a newline-terminated ASCII request with tab-separated fields. The listener recognizes a trailing CR before LF. Mutations use hexadecimal keys and values, including zero-length values. In the following table, the command words are uppercase. Names shown as parameters stand for literal fields.

| Request | Response |
| --- | --- |
| `PING` | `PONG 1` |
| `SUBMIT ticket tier P:key:value D:key ...` | Optional `QUEUED ticket`, then `COMMITTED ticket original-tier sequence group watermark content-digest`, `REPLAY` with the same fields, or an error |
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
| `RELEASE generation` | Releases that gate or clears it if still armed |
| `QUIT` | `BYE` |

The wire also uses tabs in reply rows. All errors begin with `ERR`, a code, and one diagnostic. If a framed submission fails before any group begins, the worker uses `ABORTED` for requests still waiting in the queue. For the active group, I/O failure returns `UNKNOWN` and closes writer admission. Already-published reads and receipt queries continue.

A success receipt ends with a 16-digit hexadecimal content digest: FNV-1a 64-bit over the transaction's ordered mutations — the operation count, then per operation a kind byte (delete 0, put 1), the key length and bytes, and for puts the value length and bytes. An empty value and a delete hash differently, and operation order is significant. The digest covers content only; the ticket, tier and commit coordinates travel as separate receipt fields. It depends solely on the mutations, so a store reopened from a full copy reports the identical digest for the same transaction. Receipts and trace rows captured from older versions end after the watermark and carry no digest; they still reconcile by coordinates, and the audit marks each such confirmation as content-unverified.

The two listeners have independent session limits. `SUBMIT` uses the data listener. Mutating controls use the control listener. The APIs accept multiple complete request lines in one TCP session. Each response is completed before the next request in that same connection is handled.

Tickets are 1–64 ASCII letters, digits, dots, dashes or underscores. A proposal has 1–32 operations, each with a distinct 1–256 byte key. Values are at most 16 KiB. The serialized proposal limit is 64 KiB. A page limit is 1–32. Its lower bound is inclusive, its upper bound and continuation exclusive. Use a single dash for any absent bound or continuation. Live pagination may encounter newer state between pages. Pin a view and use the returned continuation on that session when a stable enumeration is needed.

The `GROUPS` diagnostic keeps the last 128 locally published groups. Its cursor is a group number, and a reported `window_gap=1` means earlier samples are missing. Historical transaction facts and offsets are available from the WAL once the store has been closed.
