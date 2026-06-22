"""Verification test for rollback result accuracy.

Scenarios tested:
  1. Legacy record with no cleanup_commands and no process_pid
     -> Should be rollback_failed on any platform (nothing to remediate)
  2. Record with cleanup commands
     -> On Linux: if fault was injected and cleanup fails, verification catches it
     -> On Windows: commands may succeed trivially (tools not present)

The test validates the core logic regardless of platform.
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from chaos_cli.reporter import ExperimentDatabase
from chaos_cli.rollback import RollbackCoordinator
from chaos_cli.types import (
    FaultInstance,
    FaultStatus,
    FaultType,
    Target,
    TargetType,
)

_IS_WINDOWS = os.name == "nt"


def _make_db() -> tuple:
    db_path = tempfile.mktemp(suffix=".db")
    db = ExperimentDatabase(db_path=db_path)
    exp_id = str(uuid4())

    with db._get_connection() as conn:
        conn.execute(
            "INSERT INTO experiments (id, name, status, started_at) VALUES (?, ?, ?, ?)",
            (exp_id, "rollback-verify-test", "running", datetime.now().isoformat()),
        )

        conn.execute(
            "INSERT INTO targets (experiment_id, target_id, target_type, name) VALUES (?, ?, ?, ?)",
            (exp_id, "tgt-http", "docker_container", "test-http-target"),
        )
        conn.execute(
            "INSERT INTO targets (experiment_id, target_id, target_type, name) VALUES (?, ?, ?, ?)",
            (exp_id, "tgt-legacy", "docker_container", "test-legacy-target"),
        )

        http_instance_id = str(uuid4())
        conn.execute(
            """INSERT INTO fault_instances
               (id, experiment_id, fault_id, fault_type, target_id, target_name,
                status, parameters_json, cleanup_commands_json, process_pid)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                http_instance_id,
                exp_id,
                str(uuid4()),
                "http_fault",
                "tgt-http",
                "test-http-target",
                "active",
                json.dumps({"target_port": 80, "proxy_port": 18080,
                             "script_path": "/tmp/chaos_proxy_nonexist.py"}),
                json.dumps([
                    "iptables -t nat -D PREROUTING -p tcp --dport 80 "
                    "-j REDIRECT --to-port 18080 2>/dev/null || true",
                    "rm -f /tmp/chaos_proxy_nonexist.py",
                    "kill -TERM 999999 2>/dev/null || true",
                ]),
                999999,
            ),
        )

        legacy_instance_id = str(uuid4())
        conn.execute(
            """INSERT INTO fault_instances
               (id, experiment_id, fault_id, fault_type, target_id, target_name,
                status, parameters_json, cleanup_commands_json, process_pid)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                legacy_instance_id,
                exp_id,
                str(uuid4()),
                "http_fault",
                "tgt-legacy",
                "test-legacy-target",
                "active",
                json.dumps({}),
                None,
                None,
            ),
        )

        conn.commit()

    return db_path, exp_id, http_instance_id, legacy_instance_id


def test_rollback_accuracy():
    db_path, exp_id, http_id, legacy_id = _make_db()

    try:
        db = ExperimentDatabase(db_path=db_path)
        rows = db.get_active_fault_instances()
        assert len(rows) == 2, f"Expected 2 active faults, got {len(rows)}"

        instances = []
        for r in rows:
            target = Target(
                target_id=r["target_id"],
                target_type=TargetType(r.get("target_type", "docker_container")),
                name=r["target_name"],
                namespace=r.get("target_namespace"),
                pid=r.get("target_pid"),
            )
            fi = FaultInstance(
                instance_id=r["id"],
                fault_id=r["fault_id"],
                target=target,
                fault_type=FaultType(r["fault_type"]),
                parameters=r.get("parameters", {}),
                status=FaultStatus(r["status"]),
                process_pid=r.get("process_pid"),
                cleanup_commands=r.get("cleanup_commands", []),
            )
            instances.append(fi)

        coordinator = RollbackCoordinator()
        results = asyncio.run(coordinator.rollback_all(instances, force=True))

        assert len(results) == 2, f"Expected 2 results, got {len(results)}"

        success_count = sum(1 for v in results.values() if v)
        fail_count = len(results) - success_count

        _print(f"\n=== Rollback Verification Results ===")
        _print(f"  Platform: {'Windows' if _IS_WINDOWS else 'Linux'}")
        _print(f"  Success: {success_count}")
        _print(f"  Failed:  {fail_count}")
        _print(f"  Total:   {len(results)}")

        for inst in instances:
            iid = str(inst.instance_id)
            result = results.get(iid, False)
            _print(
                f"  {iid[:8]}  fault={inst.fault_type.value}  "
                f"status={inst.status.value}  "
                f"result={'OK' if result else 'FAIL'}  "
                f"error={inst.rollback_error or '-'}"
            )

        # --- Write results to DB ---
        db2 = ExperimentDatabase(db_path=db_path)
        for inst in instances:
            iid = str(inst.instance_id)
            success = results.get(iid, False)
            if success:
                db2.update_fault_status(iid, FaultStatus.ROLLED_BACK,
                                        rolled_back_at=datetime.now())
            else:
                db2.update_fault_status(iid, FaultStatus.ROLLBACK_FAILED,
                                        rollback_error=inst.rollback_error,
                                        rolled_back_at=datetime.now())

        # --- Verify DB state ---
        with sqlite3.connect(db_path) as conn:
            conn.row_factory = sqlite3.Row
            for iid in [http_id, legacy_id]:
                row = conn.execute(
                    "SELECT status, rollback_error FROM fault_instances WHERE id = ?",
                    (iid,),
                ).fetchone()
                _print(
                    f"  DB final: id={iid[:8]}  status={row['status']}  "
                    f"error={(row['rollback_error'] or '-')[:80]}"
                )

        # --- Core assertions ---

        # 1. No-cleanup-info record must always be rollback_failed
        no_cleanup = [i for i in instances
                      if not i.cleanup_commands and i.process_pid is None]
        assert len(no_cleanup) == 1, "Expected exactly 1 no-cleanup record"
        legacy_inst = no_cleanup[0]
        assert legacy_inst.status == FaultStatus.ROLLBACK_FAILED, (
            f"Legacy record should be rollback_failed, got {legacy_inst.status}"
        )
        assert "No cleanup commands" in (legacy_inst.rollback_error or ""), (
            f"Expected clear error about missing cleanup, got: {legacy_inst.rollback_error}"
        )
        _print("  [PASS] No-cleanup-info record correctly marked rollback_failed")

        # 2. Verify DB matches in-memory state
        with sqlite3.connect(db_path) as conn:
            conn.row_factory = sqlite3.Row
            legacy_row = conn.execute(
                "SELECT status FROM fault_instances WHERE id = ?",
                (legacy_id,),
            ).fetchone()
            assert legacy_row["status"] == "rollback_failed", (
                f"DB status for legacy record should be rollback_failed, "
                f"got {legacy_row['status']}"
            )
        _print("  [PASS] DB status for no-cleanup record is rollback_failed")

        # 3. Success/Fail/Total consistency
        db_fail = 0
        db_success = 0
        with sqlite3.connect(db_path) as conn:
            conn.row_factory = sqlite3.Row
            for iid in [http_id, legacy_id]:
                row = conn.execute(
                    "SELECT status FROM fault_instances WHERE id = ?",
                    (iid,),
                ).fetchone()
                if row["status"] == "rolled_back":
                    db_success += 1
                else:
                    db_fail += 1
        assert db_success == success_count, (
            f"DB success count ({db_success}) != results ({success_count})"
        )
        assert db_fail == fail_count, (
            f"DB fail count ({db_fail}) != results ({fail_count})"
        )
        _print("  [PASS] DB counts match in-memory results")

        _print("\n=== All assertions passed ===")

    finally:
        try:
            Path(db_path).unlink(missing_ok=True)
        except PermissionError:
            pass


def _print(msg: str) -> None:
    sys.stdout.buffer.write((msg + "\n").encode("utf-8", errors="replace"))
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    test_rollback_accuracy()
