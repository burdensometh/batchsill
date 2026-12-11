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
| `STATUS` | Service PID, uptime, watermarks, stage, queue occupancy, per-tier seat accounting (`waiters`, `ord_seated`, `rush_seated`, `seat_limit`, `rush_reserve`, `ord_capacity`) and `rush_addr`/`rush_sessions`, plus policy generation |
| `METRICS` | Process limits (including `rush_seats`), counters and microsecond histograms, then `END` |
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

The APIs accept multiple complete request lines in one TCP session. Each response is completed before the next request in that same connection is handled.

## Listeners and the reserved rush lane

The service may expose three loopback listeners, each with its own connection-permit pool:

- the **data listener** (`--data`, default `127.0.0.1:7410`) is the general submission endpoint used by `call`, `session` and `load`; its connection cap is `--data-sessions` (default 64);
- the **control listener** (`--control`, default `127.0.0.1:7411`) serves status, metrics, policy and fault controls; its cap is `--control-sessions` (default 8);
- the **rush listener** (`--rush-data ADDRESS`, also accepted as `--rush-address`, `--rush-listen` or `--rush`; the standalone binary defaults it to `127.0.0.1:7412`; pass `off`, `none`, `disabled` or `-` to disable) is the reserved ingress for urgent traffic; its cap is `--rush-sessions` (default 8).

At startup the service prints the stable readiness line `LISTEN\tdata-address\tcontrol-address\tpid` and, when the rush lane bound successfully, an additional `RUSH_LISTEN\trush-address\trush-session-limit` line. `STATUS` also reports `rush_addr` (or `-` when disabled) and `rush_sessions`. Every configured address must be loopback. A failure to bind the default rush endpoint is reported on stderr and the service continues with data and control only; a bind failure for an explicitly provided rush address is a startup error like the other listeners.

A connection on the rush listener may only submit `tier=rush` transactions; an ordinary-tier `SUBMIT` receives `ERR PORT` and the session remains usable. Mutating controls (`SET_POLICY`, `ARM`, `RELEASE`) are accepted only on the control listener. The rush listener runs the same session protocol and the same single commit worker as the data listener: rush tickets are grouped into the same checksummed journal frames, synchronized with `File::sync_all` and published through the same catalog. The lane reserves admission capacity; it does not give rush tickets a separate writer or a bypass around durability.

Request seats are partitioned by `--seats` (total waiters, default 128) and `--rush-seats` (reserved rush seats, default 16). A brand-new ordinary submission may occupy only `seats - rush_seats` seats (reported as `ord_capacity`); once that share is full it receives `ERR BUSY` even while rush seats are free. Rush submissions draw from the reserved share and may additionally use idle ordinary seats, bounded by the total `seats` ceiling. A duplicate in-flight retry of an already admitted ticket follows its original flight and result and counts only against the total ceiling. Seat counters (`waiters`, `ord_seated`, `rush_seated`) are released only when the writer finishes the group after synchronization and publication; after a busy group drains the ordinary share frees and ordinary admissions resume normally. `METRICS` reports the configured reserve in its `LIMITS` row (`rush_seats=`) and per-tier accepted, committed, replayed, rejected and unknown counters.

Tickets are 1–64 ASCII letters, digits, dots, dashes or underscores. A proposal has 1–32 operations, each with a distinct 1–256 byte key. Values are at most 16 KiB. The serialized proposal limit is 64 KiB. A page limit is 1–32. Its lower bound is inclusive, its upper bound and continuation exclusive. Use a single dash for any absent bound or continuation. Live pagination may encounter newer state between pages. Pin a view and use the returned continuation on that session when a stable enumeration is needed.

The `GROUPS` diagnostic keeps the last 128 locally published groups. Its cursor is a group number, and a reported `window_gap=1` means earlier samples are missing. Historical transaction facts and offsets are available from the WAL once the store has been closed.
