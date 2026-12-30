"""Cross-process and multi-thread concurrency tests for PrecedentStore."""

from __future__ import annotations

import subprocess
import sys
import threading
from pathlib import Path

import pytest

from agora_governance.audit.precedent_store import Precedent, PrecedentStore


def _make_precedent(decision_id: str, category: str = "file_write") -> Precedent:
    return Precedent(
        decision_id=decision_id,
        timestamp="2026-12-29T00:00:00+00:00",
        task_id=f"task-{decision_id}",
        description=f"desc {decision_id}",
        approved=False,
        stage="shield",
        reasoning="concurrent test",
        category=category,
        review_status="adversarial_reviewed",
        source="human_approved",
    )


def test_cross_process_concurrent_appends_preserve_hash_chain(tmp_path: Path):
    db_path = tmp_path / "precedents.jsonl"
    worker_code = (
        "import sys; "
        "from agora_governance.audit.precedent_store import Precedent, PrecedentStore; "
        "db, pid_tag, n = sys.argv[1], sys.argv[2], int(sys.argv[3]); "
        "s = PrecedentStore(db); "
        "[s.add(Precedent("
        "  decision_id=f'{pid_tag}_{i}', "
        "  timestamp='2026-12-29T00:00:00+00:00', "
        "  task_id=f't-{pid_tag}-{i}', "
        "  description=f'd {pid_tag} {i}', "
        "  approved=False, "
        "  stage='shield', "
        "  reasoning='mp test', "
        "  category='test', "
        "  review_status='adversarial_reviewed', "
        "  source='human_approved'"
        ")) for i in range(n)]"
    )
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", worker_code, str(db_path), f"p{p}", "10"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for p in range(4)
    ]
    for proc in procs:
        _, err = proc.communicate(timeout=30)
        assert proc.returncode == 0, err

    store = PrecedentStore(str(db_path))
    ok, reason = store.verify_chain()
    assert ok is True, reason
    assert len(store.precedents) == 40
    assert store.load_error is None


def test_two_instances_resync_and_reject_duplicate_and_threads(tmp_path: Path):
    db_path = tmp_path / "shared.jsonl"
    s1 = PrecedentStore(str(db_path))
    s2 = PrecedentStore(str(db_path))

    s1.add(_make_precedent("dup_1"))
    with pytest.raises(ValueError, match="Duplicate decision_id"):
        s2.add(_make_precedent("dup_1"))

    s2.overrule("dup_1", reason="revoked by peer")
    s1.update_weight("dup_1", 2.5)
    ok, reason = s1.verify_chain()
    assert ok is True, reason

    s3 = PrecedentStore(str(db_path))
    p = s3.get_by_id("dup_1")
    assert p is not None and p.overruled is True and p.precedent_weight == 2.5

    # Concurrent threads on one instance
    errors: list[BaseException] = []

    def _writer(tid: int) -> None:
        try:
            for i in range(10):
                s1.add(_make_precedent(f"th_{tid}_{i}"))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=_writer, args=(t,)) for t in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    ok2, reason2 = PrecedentStore(str(db_path)).verify_chain()
    assert ok2 is True, reason2
    assert len(PrecedentStore(str(db_path)).precedents) == 41


def test_symlink_db_and_external_corruption_fail_closed(tmp_path: Path):
    import os

    real_db = tmp_path / "real.jsonl"
    s = PrecedentStore(str(real_db))
    s.add(_make_precedent("orig_1"))

    if hasattr(os, "symlink"):
        link_db = tmp_path / "link.jsonl"
        link_db.symlink_to(real_db)
        ls = PrecedentStore(str(link_db))
        assert ls.load_error is not None
        ok, _ = ls.verify_chain()
        assert ok is False

    # Already-open second instance sees external corruption and refuses to append
    peer = PrecedentStore(str(real_db))
    with open(real_db, "a", encoding="utf-8") as f:
        f.write("{corrupt json\n")
    with pytest.raises(RuntimeError, match="corrupted precedent chain"):
        peer.add(_make_precedent("after_corrupt"))
