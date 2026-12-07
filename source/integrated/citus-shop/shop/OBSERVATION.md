# API observation journal (version 1)

Set `CITUS_OBSERVATION_LOG` to an absolute local JSONL path before creating the app.
The parent directory must exist and be writable by the app user. If unset, recording
is disabled. `app.state.observation_journal` exposes the configured journal for
future manual control operations. The journal is independent of both the shop DB
and the history DB; requests do not connect to history storage. A separate collector
imports records and deduplicates by `observation_id` or `event_id`.

Each request under `/api/` gets a server-generated `X-Observation-ID` UUID response
header. A record is appended when ASGI successfully sends its final body chunk.
This measures server processing plus ASGI response delivery, not the browser's
receipt or rendering. A disconnect/exception before the final body is still an
observation, but has `completed: false` and `outcome: server_error`. Its status
remains the status already sent (possibly 200), or 500 if headers were never sent.
The observer wraps the framework error handler, so generated unexpected 500
responses also retain correlation and completion. API documentation endpoints are also recorded; business charts should
filter their route selection. Static assets are excluded.

## Request/probe record

| Field | Contract |
| --- | --- |
| `version` | `1` |
| `kind` | `request`, or `probe` for `/api/health` (exclude probes from business throughput/latency) |
| `observation_id` | Generated UUID, same value as response header |
| `started_at`, `finished_at` | UTC ISO 8601 timestamps with microseconds and `+00:00` offset |
| `duration_ms` | Nonnegative milliseconds, measured with monotonic `perf_counter` through completion/failure |
| `method` | Uppercase ASCII HTTP method, at most 16 characters; otherwise `OTHER` |
| `route` | Framework route template, e.g. `/api/stores/{sid}/orders`; `__unmatched__` for unknown/static paths |
| `path` | Optional actual path, at most 512 chars, only for a matched API route with numeric/UUID path parameters; no query string |
| `store_id` | Optional valid `sid` path parameter in 1..2147483647 |
| `status` | HTTP status sent, or 500 if no status was sent |
| `completed` | Whether the final ASGI response body was successfully sent |
| `outcome` | `success` for completed status <400; `client_error` for 4xx; `server_error` for 5xx or incomplete responses |
| `error_code` | On errors only: existing sanitized API code such as `invalid_request`/`database_unavailable`, fallback `http_<status>`, or `response_incomplete` |
| `run_id` | Optional `X-Observation-Run`, validated against `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`; invalid values omitted |

The middleware never reads/logs bodies, query strings, authorization headers,
exception text or database connection data. Error handlers provide only their
short error codes; they do not copy the error message into the journal. Use
non-sensitive run labels, since valid labels are intentionally exported.

## Manual-control event interface

```python
from shop.observation import emit_event

# Emit only after the real action/transition has been observed.
event_id = emit_event(
    app.state.observation_journal,
    source='manual-control',
    event_type='worker.stopped',
    message='Operator stopped worker-2',
    operation_id='op-42',
    metadata={'node': 'worker-2', 'result': 'stopped'},
)
```

Returns the generated UUID on successful append, otherwise `None`. This interface
records facts; it does not execute a scenario or implement queue/control actions.
It is available for task 04 integration; emitting a sample event is not evidence
that a worker action occurred.

The record contains `version: 1`, `kind: event`, `event_id`, `occurred_at` (UTC ISO),
`source`, `event_type`, `message`, optional `operation_id`, and optional `metadata`.
`source`, `event_type` and metadata keys use `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`.
`operation_id` follows the same validation as `run_id`. The message is printable
text of at most 512 characters. Metadata is a flat mapping with at most 16 keys;
values are printable strings of at most 256 characters, signed 64-bit integers,
finite floats, booleans or null. Invalid/oversized events are rejected and logged.
Callers must supply safe domain facts, never credentials, user request contents,
command output or raw exception messages.

## Storage and failure boundary

The file uses mode 0600; symlinks and non-regular files are rejected. Each record
is one JSON line, at most 16 KiB, appended in one write under an advisory file
lock. Short/failed writes roll back to the preceding record boundary while the
lock is held. Nonblocking open rejects FIFOs without hanging requests. This is a local spool,
not a database durability guarantee: abrupt machine/power failure can lose
buffered records. It is not fsynced for every request. Keep the file local and
retain it until the collector has imported its contents. Do not rotate/truncate
it independently while the collector is reading it.

Append failures are reported to `shop.observation` logger at ERROR without paths
or record contents; the API response continues. An absent record is unknown,
not a successful operation or a zero latency/throughput observation. A full disk
or unreadable spool must remain visible as a monitoring fault. A process killed
before final response handling may leave no request record; independent probes
are needed to show that failure interval.

Tests: `python -m unittest tests.test_observation -v`. These use a dedicated
unreachable DSN and standalone ASGI handlers; they do not mutate the live shop.
