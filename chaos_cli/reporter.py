"""Reporter module for storing experiment results and generating reports."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from .config import expand_path
from .logger import get_logger
from .types import ExperimentState, ExperimentStatus, FaultInstance, FaultStatus

logger = get_logger(__name__)


class ExperimentDatabase:
    """SQLite database for storing experiment records."""

    def __init__(self, db_path: Optional[str] = None) -> None:
        self.db_path = expand_path(
            db_path or "~/.chaos/experiments.db"
        )
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()
        self._migrate_schema()

    def _get_connection(self) -> sqlite3.Connection:
        """Get a database connection."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        """Initialize database schema."""
        with self._get_connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS experiments (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    config_json TEXT,
                    error TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS targets (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    experiment_id TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    target_type TEXT NOT NULL,
                    name TEXT NOT NULL,
                    namespace TEXT,
                    labels_json TEXT,
                    host_ip TEXT,
                    pod_ip TEXT,
                    pid INTEGER,
                    FOREIGN KEY (experiment_id) REFERENCES experiments(id)
                );

                CREATE TABLE IF NOT EXISTS fault_instances (
                    id TEXT PRIMARY KEY,
                    experiment_id TEXT NOT NULL,
                    fault_id TEXT NOT NULL,
                    fault_type TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    target_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    parameters_json TEXT,
                    cleanup_commands_json TEXT,
                    injected_at TEXT,
                    rolled_back_at TEXT,
                    error TEXT,
                    rollback_error TEXT,
                    process_pid INTEGER,
                    FOREIGN KEY (experiment_id) REFERENCES experiments(id)
                );

                CREATE TABLE IF NOT EXISTS assertion_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    experiment_id TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    name TEXT NOT NULL,
                    passed INTEGER NOT NULL,
                    actual_value_json TEXT,
                    expected_value_json TEXT,
                    error TEXT,
                    timestamp TEXT NOT NULL,
                    FOREIGN KEY (experiment_id) REFERENCES experiments(id)
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    experiment_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    type TEXT NOT NULL,
                    message TEXT NOT NULL,
                    data_json TEXT,
                    FOREIGN KEY (experiment_id) REFERENCES experiments(id)
                );

                CREATE INDEX IF NOT EXISTS idx_experiments_status ON experiments(status);
                CREATE INDEX IF NOT EXISTS idx_experiments_started ON experiments(started_at);
                CREATE INDEX IF NOT EXISTS idx_faults_experiment ON fault_instances(experiment_id);
                CREATE INDEX IF NOT EXISTS idx_faults_status ON fault_instances(status);
                CREATE INDEX IF NOT EXISTS idx_targets_experiment ON targets(experiment_id);
                CREATE INDEX IF NOT EXISTS idx_assertions_experiment ON assertion_results(experiment_id);
                CREATE INDEX IF NOT EXISTS idx_events_experiment ON events(experiment_id);
            """)

    def _migrate_schema(self) -> None:
        """Migrate schema by adding missing columns (backward compatible)."""
        migrations = {
            "targets": [
                ("pid", "INTEGER"),
            ],
            "fault_instances": [
                ("cleanup_commands_json", "TEXT"),
            ],
        }
        with self._get_connection() as conn:
            for table, columns in migrations.items():
                existing = {
                    row["name"] for row in
                    conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
                for col_name, col_type in columns:
                    if col_name not in existing:
                        try:
                            conn.execute(
                                f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}"
                            )
                            logger.info(
                                f"Schema migration: added column {table}.{col_name}"
                            )
                        except sqlite3.OperationalError as e:
                            logger.warning(
                                f"Schema migration: failed to add {table}.{col_name}: {e}"
                            )
            conn.commit()

    def _column_exists(self, table: str, column: str) -> bool:
        """Check if a column exists in a table."""
        with self._get_connection() as conn:
            existing = {
                row["name"] for row in
                conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            return column in existing

    def save_experiment(self, state: ExperimentState) -> None:
        """Save experiment state to database."""
        with self._get_connection() as conn:
            experiment_id = str(state.experiment_id)
            config_json = json.dumps({
                "name": state.config.name if state.config else "",
                "description": state.config.description if state.config else "",
                "faults": [
                    {
                        "fault_type": f.fault_type.value,
                        "parameters": f.parameters,
                        "duration": f.duration,
                        "target_selectors": f.target_selectors,
                        "target_ratio": f.target_ratio,
                    }
                    for f in (state.config.faults if state.config else [])
                ],
                "execution_mode": state.config.execution_mode if state.config else "serial",
                "tags": state.config.tags if state.config else [],
            }) if state.config else None

            conn.execute("""
                INSERT OR REPLACE INTO experiments
                (id, name, description, status, started_at, completed_at, config_json, error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                experiment_id,
                state.config.name if state.config else "unnamed",
                state.config.description if state.config else "",
                state.status.value,
                state.started_at.isoformat() if state.started_at else None,
                state.completed_at.isoformat() if state.completed_at else None,
                config_json,
                state.error,
            ))

            conn.execute("DELETE FROM targets WHERE experiment_id = ?", (experiment_id,))
            for target in state.targets:
                conn.execute("""
                    INSERT INTO targets
                    (experiment_id, target_id, target_type, name, namespace, labels_json, host_ip, pod_ip, pid)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    experiment_id,
                    target.target_id,
                    target.target_type.value,
                    target.name,
                    target.namespace,
                    json.dumps(target.labels),
                    target.host_ip,
                    target.pod_ip,
                    target.pid,
                ))

            conn.execute("DELETE FROM fault_instances WHERE experiment_id = ?", (experiment_id,))
            for fi in state.fault_instances:
                conn.execute("""
                    INSERT INTO fault_instances
                    (id, experiment_id, fault_id, fault_type, target_id, target_name, status,
                     parameters_json, cleanup_commands_json, injected_at, rolled_back_at,
                     error, rollback_error, process_pid)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    str(fi.instance_id),
                    experiment_id,
                    str(fi.fault_id),
                    fi.fault_type.value,
                    fi.target.target_id,
                    fi.target.name,
                    fi.status.value,
                    json.dumps(fi.parameters),
                    json.dumps(fi.cleanup_commands),
                    fi.injected_at.isoformat() if fi.injected_at else None,
                    fi.rolled_back_at.isoformat() if fi.rolled_back_at else None,
                    fi.error,
                    fi.rollback_error,
                    fi.process_pid,
                ))

            conn.execute("DELETE FROM assertion_results WHERE experiment_id = ?", (experiment_id,))
            for phase in ["pre_check_result", "post_check_result"]:
                check_result = getattr(state, phase, None)
                if check_result:
                    for assertion in check_result.assertions:
                        conn.execute("""
                            INSERT INTO assertion_results
                            (experiment_id, phase, name, passed, actual_value_json,
                             expected_value_json, error, timestamp)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """, (
                            experiment_id,
                            phase.replace("_result", ""),
                            assertion.name,
                            1 if assertion.passed else 0,
                            json.dumps(assertion.actual_value) if assertion.actual_value is not None else None,
                            json.dumps(assertion.expected_value) if assertion.expected_value is not None else None,
                            assertion.error,
                            assertion.timestamp.isoformat(),
                        ))

            conn.execute("DELETE FROM events WHERE experiment_id = ?", (experiment_id,))
            for event in state.events:
                conn.execute("""
                    INSERT INTO events
                    (experiment_id, timestamp, type, message, data_json)
                    VALUES (?, ?, ?, ?, ?)
                """, (
                    experiment_id,
                    event["timestamp"],
                    event["type"],
                    event["message"],
                    json.dumps({k: v for k, v in event.items() if k not in ["timestamp", "type", "message"]}),
                ))

            conn.commit()
            logger.debug(f"Saved experiment {experiment_id} to database")

    def get_experiment(self, experiment_id: str) -> Optional[Dict[str, Any]]:
        """Get experiment details by ID."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM experiments WHERE id = ?",
                (experiment_id,)
            ).fetchone()
            if not row:
                return None

            result = dict(row)
            if result["config_json"]:
                result["config"] = json.loads(result["config_json"])
            return result

    def list_experiments(
        self,
        limit: int = 50,
        status: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """List recent experiments."""
        query = "SELECT * FROM experiments"
        params: List[Any] = []

        if status:
            query += " WHERE status = ?"
            params.append(status)

        query += " ORDER BY started_at DESC LIMIT ?"
        params.append(limit)

        with self._get_connection() as conn:
            rows = conn.execute(query, params).fetchall()
            return [dict(row) for row in rows]

    def get_fault_instances(self, experiment_id: str) -> List[Dict[str, Any]]:
        """Get fault instances for an experiment."""
        with self._get_connection() as conn:
            rows = conn.execute("""
                SELECT fi.*, t.pid AS target_pid, t.target_type AS target_type, t.namespace AS target_namespace
                FROM fault_instances fi
                LEFT JOIN targets t ON fi.experiment_id = t.experiment_id AND fi.target_id = t.target_id
                WHERE fi.experiment_id = ?
                ORDER BY fi.injected_at
            """, (experiment_id,)).fetchall()

            results = []
            for row in rows:
                d = dict(row)
                if d["parameters_json"]:
                    d["parameters"] = json.loads(d["parameters_json"])
                if d.get("cleanup_commands_json"):
                    d["cleanup_commands"] = json.loads(d["cleanup_commands_json"])
                else:
                    d["cleanup_commands"] = []
                results.append(d)
            return results

    def get_active_fault_instances(self) -> List[Dict[str, Any]]:
        """Get fault instances that are still active or previously failed to roll back."""
        with self._get_connection() as conn:
            rows = conn.execute("""
                SELECT fi.*, t.pid AS target_pid, t.target_type AS target_type, t.namespace AS target_namespace,
                       e.name AS experiment_name
                FROM fault_instances fi
                LEFT JOIN targets t ON fi.experiment_id = t.experiment_id AND fi.target_id = t.target_id
                JOIN experiments e ON fi.experiment_id = e.id
                WHERE fi.status IN ('active', 'rollback_failed')
                ORDER BY fi.injected_at
            """).fetchall()

            results = []
            for row in rows:
                d = dict(row)
                if d["parameters_json"]:
                    d["parameters"] = json.loads(d["parameters_json"])
                if d.get("cleanup_commands_json"):
                    d["cleanup_commands"] = json.loads(d["cleanup_commands_json"])
                else:
                    d["cleanup_commands"] = []
                results.append(d)
            return results

    def update_fault_status(
        self,
        instance_id: str,
        status: FaultStatus,
        rollback_error: Optional[str] = None,
        rolled_back_at: Optional[datetime] = None,
    ) -> None:
        """Update a fault instance's status and rollback metadata in the DB."""
        with self._get_connection() as conn:
            conn.execute("""
                UPDATE fault_instances
                SET status = ?,
                    rollback_error = ?,
                    rolled_back_at = ?
                WHERE id = ?
            """, (
                status.value,
                rollback_error,
                rolled_back_at.isoformat() if rolled_back_at else None,
                str(instance_id),
            ))
            conn.commit()
            logger.debug(
                f"Updated fault {instance_id} status -> {status.value}"
            )

    def get_assertion_results(self, experiment_id: str) -> List[Dict[str, Any]]:
        """Get assertion results for an experiment."""
        with self._get_connection() as conn:
            rows = conn.execute("""
                SELECT * FROM assertion_results
                WHERE experiment_id = ?
                ORDER BY phase, timestamp
            """, (experiment_id,)).fetchall()

            results = []
            for row in rows:
                d = dict(row)
                if d["actual_value_json"]:
                    d["actual_value"] = json.loads(d["actual_value_json"])
                if d["expected_value_json"]:
                    d["expected_value"] = json.loads(d["expected_value_json"])
                results.append(d)
            return results

    def get_events(self, experiment_id: str) -> List[Dict[str, Any]]:
        """Get events timeline for an experiment."""
        with self._get_connection() as conn:
            rows = conn.execute("""
                SELECT * FROM events
                WHERE experiment_id = ?
                ORDER BY timestamp
            """, (experiment_id,)).fetchall()

            results = []
            for row in rows:
                d = dict(row)
                if d["data_json"]:
                    d["data"] = json.loads(d["data_json"])
                results.append(d)
            return results


class MarkdownReporter:
    """Generates Markdown reports from experiment results."""

    def __init__(self, output_dir: Optional[str] = None) -> None:
        self.output_dir = Path(expand_path(output_dir or "~/.chaos/reports"))
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def generate_report(
        self,
        state: ExperimentState,
        output_file: Optional[str] = None,
    ) -> str:
        """Generate a complete Markdown report."""
        experiment_id = str(state.experiment_id)
        if not output_file:
            output_file = self.output_dir / f"experiment_{experiment_id}.md"

        lines: List[str] = []

        lines.append(f"# Chaos Experiment Report: {state.config.name if state.config else 'Unnamed'}")
        lines.append("")
        lines.append(f"**Experiment ID**: `{experiment_id}`")
        lines.append(f"**Status**: {self._status_badge(state.status)}")
        if state.config:
            lines.append(f"**Description**: {state.config.description}")
        lines.append(f"**Started At**: {state.started_at.strftime('%Y-%m-%d %H:%M:%S') if state.started_at else 'N/A'}")
        lines.append(f"**Completed At**: {state.completed_at.strftime('%Y-%m-%d %H:%M:%S') if state.completed_at else 'N/A'}")
        lines.append(f"**Duration**: {self._format_duration(state.started_at, state.completed_at)}")
        if state.error:
            lines.append(f"**Error**: {state.error}")
        lines.append("")

        lines.append("## Summary")
        lines.append("")
        lines.append(self._generate_summary_table(state))
        lines.append("")

        lines.append("## Timeline")
        lines.append("")
        lines.append("| Time | Type | Message | Details |")
        lines.append("|------|------|---------|---------|")
        for event in state.events:
            timestamp = event["timestamp"]
            event_type = event["type"]
            message = event["message"]
            details = json.dumps({k: v for k, v in event.items() if k not in ["timestamp", "type", "message"]})
            lines.append(f"| {timestamp} | {event_type} | {message} | `{details}` |")
        lines.append("")

        lines.append("## Fault Injections")
        lines.append("")
        lines.append("| Instance ID | Fault Type | Target | Status | Injected At | Rolled Back At |")
        lines.append("|-------------|------------|--------|--------|-------------|----------------|")
        for fi in state.fault_instances:
            injected_at = fi.injected_at.strftime("%H:%M:%S") if fi.injected_at else "N/A"
            rolled_back_at = fi.rolled_back_at.strftime("%H:%M:%S") if fi.rolled_back_at else "N/A"
            lines.append(
                f"| `{fi.instance_id}` | {fi.fault_type.value} | {fi.target.name} | "
                f"{self._fault_status_badge(fi.status)} | {injected_at} | {rolled_back_at} |"
            )
        lines.append("")

        if state.fault_instances:
            lines.append("### Fault Parameters")
            lines.append("")
            for fi in state.fault_instances:
                lines.append(f"#### {fi.fault_type.value} - {fi.target.name}")
                lines.append("")
                lines.append("```json")
                lines.append(json.dumps(fi.parameters, indent=2, ensure_ascii=False))
                lines.append("```")
                lines.append("")

        lines.append("## Steady State Check Results")
        lines.append("")

        if state.pre_check_result:
            lines.append("### Pre-Experiment Check")
            lines.append("")
            lines.append(self._generate_assertion_table(state.pre_check_result.assertions))
            lines.append("")

        if state.post_check_result:
            lines.append("### Post-Experiment Check")
            lines.append("")
            lines.append(self._generate_assertion_table(state.post_check_result.assertions))
            lines.append("")

        if state.pre_check_result and state.post_check_result:
            lines.append("## Steady State Comparison")
            lines.append("")
            lines.append(self._generate_comparison_table(state))
            lines.append("")

        lines.append("## Targets")
        lines.append("")
        lines.append("| Name | Type | Namespace | IP | Labels |")
        lines.append("|------|------|-----------|----|--------|")
        for target in state.targets:
            labels_str = ", ".join([f"{k}={v}" for k, v in target.labels.items()]) or "N/A"
            ip = target.pod_ip or target.host_ip or "N/A"
            lines.append(
                f"| {target.name} | {target.target_type.value} | {target.namespace or 'N/A'} | "
                f"{ip} | {labels_str} |"
            )
        lines.append("")

        lines.append("---")
        lines.append("")
        lines.append(f"*Report generated by Chaos CLI at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}*")

        report_content = "\n".join(lines)

        output_path = Path(output_file)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(report_content)

        logger.info(f"Report generated: {output_path}")
        return str(output_path)

    def _status_badge(self, status: ExperimentStatus) -> str:
        """Get markdown badge for experiment status."""
        status_colors = {
            ExperimentStatus.COMPLETED: "brightgreen",
            ExperimentStatus.ROLLBACK_COMPLETED: "green",
            ExperimentStatus.STEADY_STATE_VIOLATED: "orange",
            ExperimentStatus.FAILED: "red",
            ExperimentStatus.ROLLBACK_FAILED: "red",
            ExperimentStatus.RUNNING: "blue",
            ExperimentStatus.PENDING: "lightgrey",
        }
        color = status_colors.get(status, "lightgrey")
        return f"![{status.value}](https://img.shields.io/badge/status-{status.value}-{color})"

    def _fault_status_badge(self, status: FaultStatus) -> str:
        """Get formatted status string for fault instance."""
        status_emoji = {
            FaultStatus.ACTIVE: "🟢",
            FaultStatus.ROLLED_BACK: "✅",
            FaultStatus.FAILED: "❌",
            FaultStatus.PENDING: "⏳",
            FaultStatus.INJECTING: "⚙️",
            FaultStatus.ROLLING_BACK: "🔄",
        }
        emoji = status_emoji.get(status, "")
        return f"{emoji} {status.value}"

    def _generate_summary_table(self, state: ExperimentState) -> str:
        """Generate experiment summary table."""
        total_faults = len(state.fault_instances)
        successful_faults = sum(1 for fi in state.fault_instances if fi.status in [FaultStatus.ACTIVE, FaultStatus.ROLLED_BACK])
        failed_faults = total_faults - successful_faults

        pre_passed = state.pre_check_result and state.pre_check_result.all_passed
        post_passed = state.post_check_result and state.post_check_result.all_passed

        lines = [
            "| Metric | Value |",
            "|--------|-------|",
            f"| Total Targets | {len(state.targets)} |",
            f"| Total Fault Injections | {total_faults} |",
            f"| Successful Faults | {successful_faults} |",
            f"| Failed Faults | {failed_faults} |",
        ]

        if state.config:
            lines.append(f"| Execution Mode | {state.config.execution_mode} |")

        if state.pre_check_result:
            pre_count = len(state.pre_check_result.assertions)
            pre_passed_count = sum(1 for a in state.pre_check_result.assertions if a.passed)
            lines.append(f"| Pre-check Assertions | {pre_passed_count}/{pre_count} passed |")

        if state.post_check_result:
            post_count = len(state.post_check_result.assertions)
            post_passed_count = sum(1 for a in state.post_check_result.assertions if a.passed)
            lines.append(f"| Post-check Assertions | {post_passed_count}/{post_count} passed |")

        return "\n".join(lines)

    def _generate_assertion_table(self, assertions: List) -> str:
        """Generate assertion results table."""
        lines = [
            "| Assertion | Status | Actual | Expected | Error |",
            "|-----------|--------|--------|----------|-------|",
        ]

        for assertion in assertions:
            status = "✅ Passed" if assertion.passed else "❌ Failed"
            actual = str(assertion.actual_value)[:50] if assertion.actual_value is not None else "N/A"
            expected = str(assertion.expected_value)[:50] if assertion.expected_value is not None else "N/A"
            error = assertion.error or "N/A"
            lines.append(f"| {assertion.name} | {status} | `{actual}` | `{expected}` | {error} |")

        return "\n".join(lines)

    def _generate_comparison_table(self, state: ExperimentState) -> str:
        """Generate steady state comparison table."""
        lines = [
            "| Assertion | Pre-check | Post-check | Change |",
            "|-----------|-----------|------------|--------|",
        ]

        pre_map = {a.name: a for a in state.pre_check_result.assertions}
        post_map = {a.name: a for a in state.post_check_result.assertions}

        for name in set(list(pre_map.keys()) + list(post_map.keys())):
            pre = pre_map.get(name)
            post = post_map.get(name)

            pre_status = "✅" if (pre and pre.passed) else "❌" if pre else "N/A"
            post_status = "✅" if (post and post.passed) else "❌" if post else "N/A"

            if pre and post:
                if pre.passed and not post.passed:
                    change = "🔴 Degraded"
                elif not pre.passed and post.passed:
                    change = "🟢 Improved"
                elif pre.passed == post.passed:
                    change = "⚪ No change"
                else:
                    change = "⚪ Unknown"
            else:
                change = "⚪ Missing data"

            lines.append(f"| {name} | {pre_status} | {post_status} | {change} |")

        return "\n".join(lines)

    @staticmethod
    def _format_duration(start: Optional[datetime], end: Optional[datetime]) -> str:
        """Format duration between two datetimes."""
        if not start or not end:
            return "N/A"
        delta = end - start
        total_seconds = int(delta.total_seconds())
        minutes, seconds = divmod(total_seconds, 60)
        hours, minutes = divmod(minutes, 60)
        if hours > 0:
            return f"{hours}h {minutes}m {seconds}s"
        elif minutes > 0:
            return f"{minutes}m {seconds}s"
        else:
            return f"{seconds}s"


class Reporter:
    """Combined reporter with database storage and report generation."""

    def __init__(
        self,
        db_path: Optional[str] = None,
        report_output_dir: Optional[str] = None,
    ) -> None:
        self.database = ExperimentDatabase(db_path)
        self.markdown = MarkdownReporter(report_output_dir)

    def record_experiment(self, state: ExperimentState) -> None:
        """Save experiment to database."""
        self.database.save_experiment(state)

    def generate_markdown_report(
        self,
        state: ExperimentState,
        output_file: Optional[str] = None,
    ) -> str:
        """Generate markdown report for an experiment."""
        return self.markdown.generate_report(state, output_file)

    def record_and_report(
        self,
        state: ExperimentState,
        output_file: Optional[str] = None,
    ) -> str:
        """Save to database and generate report."""
        self.record_experiment(state)
        return self.generate_markdown_report(state, output_file)
