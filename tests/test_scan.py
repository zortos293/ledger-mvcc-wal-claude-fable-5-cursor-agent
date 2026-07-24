"""Range scan ordering, bounds, limits, tombstones, and snapshots."""

# Expected ascending UTF-8 byte order: uppercase ASCII < lowercase ASCII
# < multi-byte characters ("Å" = C3 85, "é" = C3 A9).
KEYS = ["Apple", "Banana", "apple", "banana", "zebra", "\u00c5ngstr\u00f6m", "\u00e9clair"]


def _load(db):
    tx = db.begin()
    for i, key in enumerate(KEYS):
        db.put(tx, key, f"v{i}")
    assert db.commit(tx)["ok"] is True


def test_full_scan_utf8_byte_order(spawn):
    db = spawn()
    _load(db)
    tx = db.begin()
    entries = db.scan(tx)
    assert [e["key"] for e in entries] == KEYS
    assert sorted(KEYS, key=lambda k: k.encode("utf-8")) == KEYS  # sanity


def test_start_inclusive_end_exclusive(spawn):
    db = spawn()
    _load(db)
    tx = db.begin()
    entries = db.scan(tx, start="apple", end="zebra")
    assert [e["key"] for e in entries] == ["apple", "banana"]
    # end equal to an existing key excludes it; start equal includes it.
    entries = db.scan(tx, start="Apple", end="Banana")
    assert [e["key"] for e in entries] == ["Apple"]


def test_unbounded_sides(spawn):
    db = spawn()
    _load(db)
    tx = db.begin()
    assert [e["key"] for e in db.scan(tx, start="banana")] == KEYS[3:]
    assert [e["key"] for e in db.scan(tx, end="banana")] == KEYS[:3]
    # omitted bounds behave like null
    entries = db.ok({"op": "scan", "tx": tx})["entries"]
    assert [e["key"] for e in entries] == KEYS


def test_limit_truncates(spawn):
    db = spawn()
    _load(db)
    tx = db.begin()
    entries = db.scan(tx, limit=3)
    assert [e["key"] for e in entries] == KEYS[:3]
    assert len(db.scan(tx, limit=1)) == 1


def test_tombstones_excluded(spawn):
    db = spawn()
    _load(db)
    tx = db.begin()
    db.delete(tx, "banana")
    assert db.commit(tx)["ok"] is True
    tx2 = db.begin()
    keys = [e["key"] for e in db.scan(tx2)]
    assert "banana" not in keys
    assert len(keys) == len(KEYS) - 1


def test_scan_respects_snapshot_and_own_writes(spawn):
    db = spawn()
    db.set_kv("a", "1")
    tx = db.begin()
    db.set_kv("later", "x")  # committed after tx's snapshot
    db.put(tx, "mine", "own-write")
    entries = db.scan(tx)
    assert entries == [
        {"key": "a", "value": "1"},
        {"key": "mine", "value": "own-write"},
    ]
