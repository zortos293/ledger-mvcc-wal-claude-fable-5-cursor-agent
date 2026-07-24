"""Single-writer directory lock, released automatically on process death."""


def test_second_process_reports_locked_and_exits_2(spawn, tmp_path):
    data = tmp_path / "db"
    first = spawn(data)
    first.set_kv("k", "v")

    second = spawn(data, wait_ready=False)
    assert second.read_line() == {"ok": False, "error": "locked"}
    assert second.proc.wait(timeout=10) == 2

    # The first process is unaffected.
    assert first.stats()["seq"] == 1


def test_killed_process_does_not_hold_the_lock(spawn, tmp_path):
    data = tmp_path / "db"
    first = spawn(data)
    seq = first.set_kv("k", "v")
    first.kill()  # hard kill: no cleanup, lock file left behind on disk

    third = spawn(data)  # must open successfully
    assert third.ready["seq"] == seq
    tx = third.begin()
    assert third.get(tx, "k") == "v"


def test_lock_released_after_clean_close(spawn, tmp_path):
    data = tmp_path / "db"
    first = spawn(data)
    first.close()
    second = spawn(data)
    assert second.ready["ok"] is True
