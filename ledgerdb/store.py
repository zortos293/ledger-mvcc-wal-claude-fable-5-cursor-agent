"""Storage engine: multi-version key store, write-ahead log, checkpoint snapshot.

On-disk layout inside the data directory:

  wal.log        length-prefixed, CRC32-checksummed commit records
  snapshot.json  checkpoint of committed state: {"seq": N, "data": {key: value}}
  lock           lock file (see lock.py)

Each WAL record is:

  4 bytes big-endian payload length
  4 bytes big-endian CRC32 of the payload
  payload: UTF-8 JSON {"seq": <int>, "w": {key: value-or-null}}

null in the write map is a tombstone (delete).
"""

import json
import os
import struct
import sys
import zlib

_HEADER = struct.Struct(">II")  # payload length, crc32
_MAX_RECORD_BYTES = 64 * 1024 * 1024  # sanity bound when parsing headers


class Conflict(Exception):
    """A commit lost a write-write race."""


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.snapshot_path = os.path.join(data_dir, "snapshot.json")
        self.wal_path = os.path.join(data_dir, "wal.log")
        # key -> list of (seq, value or None) in ascending seq order.
        self.versions = {}
        self.seq = 0
        self._load_snapshot()
        self._recover_wal()
        self._wal = open(self.wal_path, "ab")

    # ------------------------------------------------------------------ open

    def _load_snapshot(self):
        try:
            with open(self.snapshot_path, "r", encoding="utf-8") as f:
                snap = json.load(f)
        except FileNotFoundError:
            return
        base_seq = snap["seq"]
        self.seq = base_seq
        for key, value in snap["data"].items():
            self.versions[key] = [(base_seq, value)]

    def _recover_wal(self):
        """Replay complete, checksum-valid records; truncate the torn tail."""
        if not os.path.exists(self.wal_path):
            with open(self.wal_path, "wb"):
                pass
            return
        with open(self.wal_path, "r+b") as f:
            size = os.fstat(f.fileno()).st_size
            good_end = 0
            while True:
                header = f.read(_HEADER.size)
                if len(header) < _HEADER.size:
                    break
                length, crc = _HEADER.unpack(header)
                if length > _MAX_RECORD_BYTES or f.tell() + length > size:
                    break  # header is garbage or record is incomplete
                payload = f.read(length)
                if zlib.crc32(payload) != crc:
                    break
                try:
                    record = json.loads(payload)
                    seq = record["seq"]
                    writes = record["w"]
                except (ValueError, KeyError, TypeError):
                    break
                self._apply(seq, writes)
                good_end = f.tell()
            if good_end < size:
                print(
                    f"ledgerdb: discarding {size - good_end} torn WAL bytes "
                    f"at offset {good_end}",
                    file=sys.stderr,
                )
                f.seek(good_end)
                f.truncate()
                f.flush()
                os.fsync(f.fileno())

    def _apply(self, seq, writes):
        for key, value in writes.items():
            self.versions.setdefault(key, []).append((seq, value))
        if seq > self.seq:
            self.seq = seq

    # ----------------------------------------------------------------- reads

    def read(self, key, snapshot):
        """Committed value visible at `snapshot`, or None if absent/deleted."""
        for seq, value in reversed(self.versions.get(key, ())):
            if seq <= snapshot:
                return value
        return None

    def key_count(self):
        """Number of live keys in the current committed state."""
        return sum(1 for vs in self.versions.values() if vs[-1][1] is not None)

    def wal_bytes(self):
        return os.path.getsize(self.wal_path)

    def snapshot_bytes(self):
        try:
            return os.path.getsize(self.snapshot_path)
        except FileNotFoundError:
            return 0

    # ---------------------------------------------------------------- commit

    def commit(self, snapshot, writes):
        """Durably commit `writes` (key -> value or None tombstone).

        Raises Conflict if any written key has a committed version newer than
        `snapshot` (first committer wins). Returns the commit seq; an empty
        write set does not advance seq.
        """
        for key in writes:
            versions = self.versions.get(key)
            if versions and versions[-1][0] > snapshot:
                raise Conflict(key)
        if not writes:
            return self.seq
        seq = self.seq + 1
        payload = json.dumps({"seq": seq, "w": writes}).encode("utf-8")
        self._wal.write(_HEADER.pack(len(payload), zlib.crc32(payload)))
        self._wal.write(payload)
        self._wal.flush()
        os.fsync(self._wal.fileno())
        self._apply(seq, writes)
        return seq

    # ------------------------------------------------------------ checkpoint

    def checkpoint(self):
        """Fold committed state into snapshot.json and truncate the WAL.

        The snapshot is written to a temp file and atomically renamed into
        place, so a crash mid-checkpoint leaves either the old or the new
        snapshot, never a broken one. The WAL is only truncated after the
        rename succeeds.
        """
        data = {}
        for key, versions in self.versions.items():
            value = versions[-1][1]
            if value is not None:
                data[key] = value
        tmp_path = self.snapshot_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"seq": self.seq, "data": data}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self.snapshot_path)
        self._wal.close()
        with open(self.wal_path, "wb") as f:
            f.flush()
            os.fsync(f.fileno())
        self._wal = open(self.wal_path, "ab")
        return self.seq
