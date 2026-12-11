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
| `SUBSCRIBE name` | `SUBSCRIBED name cursor`, creating a durable cursor at group 0 when the name is unknown and returning the stored cursor otherwise |
| `PULL name limit` | `BATCH count` followed by one `STREAM group first watermark transactions` … `END` block per published group; `BATCH 0` when no group is new. Inside each block, `TXN ticket tier sequence operations` precedes its `OP P key value` or `OP D key` rows |
| `ACK name group` | `ACKED name cursor`, durably advancing the cursor once the downstream has persisted the group |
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

The two listeners have independent session limits. `SUBMIT` uses the data listener. Mutating controls use the control listener. The APIs accept multiple complete request lines in one TCP session. Each response is completed before the next request in that same connection is handled.

Tickets are 1–64 ASCII letters, digits, dots, dashes or underscores. A proposal has 1–32 operations, each with a distinct 1–256 byte key. Values are at most 16 KiB. The serialized proposal limit is 64 KiB. A page limit is 1–32. Its lower bound is inclusive, its upper bound and continuation exclusive. Use a single dash for any absent bound or continuation. Live pagination may encounter newer state between pages. Pin a view and use the returned continuation on that session when a stable enumeration is needed.

Subscription names follow the same character rules as tickets and are independent of them. Each subscription keeps a durable cursor, the number of the last group the downstream acknowledged, in `subscriptions/name` inside the store. `PULL` returns only groups already published: a frame that was synchronized but never published is never streamed. Pulls are non-blocking, so a downstream that stops reading never stalls the writer; its lag grows and is reported by `METRICS` as `SUBSCRIPTION` rows. Groups redeliver until acknowledged (at-least-once), and an acknowledgement must follow the current cursor and name a published group. Cursors survive a process reopen, so a downstream resumes at the group immediately after its last acknowledgement.

The `GROUPS` diagnostic keeps the last 128 locally published groups. Its cursor is a group number, and a reported `window_gap=1` means earlier samples are missing. Historical transaction facts and offsets are available from the WAL once the store has been closed.
