# ledgerdb

An embedded, crash-safe, transactional key-value store in pure Python (3.11+,
standard library only). It provides snapshot-isolated transactions via MVCC,
commit-time write-write conflict detection, a checksummed write-ahead log with
torn-tail recovery, checkpointing, and a single-writer directory lock.

## Running

```sh
python -m ledgerdb --data <dir>
```

The process speaks newline-delimited JSON on stdin/stdout: one request per
line, exactly one response line per request, in request order. On a successful
open it prints one ready line and waits for requests:

```json
{"ok": true, "op": "ready", "seq": 0}
```

If another live process holds the data directory it prints
`{"ok": false, "error": "locked"}` and exits with code 2. EOF on stdin (or
`{"op": "close"}`) exits cleanly with code 0.

Example session:

```
> {"op":"begin"}
< {"ok": true, "tx": 1, "snapshot": 0}
> {"op":"put","tx":1,"key":"greeting","value":"hello"}
< {"ok": true}
> {"op":"commit","tx":1}
< {"ok": true, "seq": 1}
```

Supported ops: `begin` (optionally `"readonly": true`), `get`, `put`,
`delete`, `scan` (`start` inclusive, `end` exclusive, `limit` 1–10000,
default 1000), `commit`, `abort`, `checkpoint`, `stats`, `crash`
(immediate `os._exit`, for durability testing), and `close`.

## Data directory layout

| File | Purpose |
| --- | --- |
| `wal.log` | Write-ahead log. One record per commit: 4-byte big-endian payload length, 4-byte big-endian CRC32, then a UTF-8 JSON payload `{"seq": N, "w": {key: value-or-null}}` (null = tombstone). Each commit is fsynced before it is acknowledged. |
| `snapshot.json` | Checkpoint of committed state, `{"seq": N, "data": {key: value}}`. Written to a temp file and atomically renamed, so it is always either the old or the new complete snapshot. |
| `lock` | Lock file. The lock itself is an OS-level file lock (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows) that the operating system releases when the process dies, so a directory left behind by a killed process is never stuck locked. |

On open, the store loads `snapshot.json` (if present), then replays `wal.log`
record by record. The first incomplete or checksum-failing record ends the
replay and the WAL is truncated to the end of the last valid record before any
new writes are accepted. `checkpoint` folds the committed state into
`snapshot.json` and truncates the WAL.

## Semantics in brief

- **Snapshot isolation**: a transaction reads committed state as of the `seq`
  it observed at `begin`; later commits by others are invisible to it. Its own
  uncommitted writes are visible to itself (including in `scan`) and vanish on
  `abort`.
- **Conflicts**: write-write only, detected at commit, first committer wins;
  the loser gets `conflict` and is finished. Read-write conflicts (write skew)
  are allowed, and read-only transactions never conflict.
- **Sequence**: a commit that writes at least one key advances `seq` by one;
  empty or read-only commits return the current `seq` unchanged.
- **Keys/values**: UTF-8 strings; keys are 1–512 bytes, values up to 65536
  bytes. Scans order keys by ascending UTF-8 bytes.

## Running the tests

The tests need `pytest` (the only test dependency; the runtime has none):

```sh
pip install pytest
pytest -q
```

The suite spawns real `python -m ledgerdb` subprocesses and covers the wire
protocol, isolation, conflict detection, scans, crash durability, torn-WAL
recovery, checkpointing, and directory locking.
