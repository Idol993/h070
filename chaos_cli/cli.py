"""Chaos CLI - Distributed System Fault Injection and Chaos Testing Tool."""
from __future__ import annotations

import asyncio
import json
import os
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import click
from rich.align import Align
from rich.console import Console, Group
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.table import Table
from rich.text import Text

from .config import ConfigLoader, load_experiment_file
from .experiment import ExperimentEngine, ExperimentPhase
from .logger import setup_logger
from .reporter import Reporter
from .rollback import RollbackCoordinator
from .targets.docker_discovery import DockerTargetDiscovery
from .targets.k8s_discovery import K8sTargetDiscovery
from .types import (
    ExperimentConfig,
    ExperimentState,
    ExperimentStatus,
    FaultConfig,
    FaultInstance,
    FaultStatus,
    FaultType,
    SteadyStateAssertion,
    Target,
)
from .utils import filter_targets

console = Console()
config_loader = ConfigLoader()


class Dashboard:
    """Rich-based real-time dashboard for chaos experiments."""

    def __init__(self, experiment_name: str = "Chaos Experiment") -> None:
        self.experiment_name = experiment_name
        self.state: Optional[ExperimentState] = None
        self.phase = ExperimentPhase.INIT
        self.error_message: Optional[str] = None
        self.start_time = time.time()

    def set_state(self, state: ExperimentState) -> None:
        """Update dashboard with latest experiment state."""
        self.state = state

    def set_phase(self, phase: ExperimentPhase) -> None:
        """Update current phase."""
        self.phase = phase

    def set_error(self, error: str) -> None:
        """Set error message."""
        self.error_message = error

    def _get_status_color(self, status: ExperimentStatus) -> str:
        """Get color for experiment status."""
        colors = {
            ExperimentStatus.PENDING: "yellow",
            ExperimentStatus.RUNNING: "blue",
            ExperimentStatus.PAUSED: "yellow",
            ExperimentStatus.COMPLETED: "green",
            ExperimentStatus.ROLLBACK_COMPLETED: "green",
            ExperimentStatus.FAILED: "red",
            ExperimentStatus.ROLLBACK_FAILED: "red",
            ExperimentStatus.ROLLBACK_IN_PROGRESS: "yellow",
            ExperimentStatus.STEADY_STATE_VIOLATED: "orange",
        }
        return colors.get(status, "white")

    def _get_fault_status_color(self, status: FaultStatus) -> str:
        """Get color for fault status."""
        colors = {
            FaultStatus.PENDING: "yellow",
            FaultStatus.INJECTING: "blue",
            FaultStatus.ACTIVE: "green",
            FaultStatus.ROLLING_BACK: "yellow",
            FaultStatus.ROLLED_BACK: "green",
            FaultStatus.FAILED: "red",
        }
        return colors.get(status, "white")

    def _get_phase_color(self, phase: ExperimentPhase) -> str:
        """Get color for phase."""
        phase_colors = {
            ExperimentPhase.INIT: "white",
            ExperimentPhase.TARGET_DISCOVERY: "cyan",
            ExperimentPhase.PRE_CHECK: "blue",
            ExperimentPhase.FAULT_INJECTION: "magenta",
            ExperimentPhase.FAULT_ACTIVE: "red",
            ExperimentPhase.POST_CHECK: "blue",
            ExperimentPhase.ROLLBACK: "yellow",
            ExperimentPhase.COMPLETED: "green",
            ExperimentPhase.FAILED: "red",
        }
        return phase_colors.get(phase, "white")

    def __rich__(self) -> Panel:
        """Render the dashboard."""
        elapsed = int(time.time() - self.start_time)
        minutes, seconds = divmod(elapsed, 60)

        header = Table.grid(expand=True)
        header.add_column(justify="left")
        header.add_column(justify="center")
        header.add_column(justify="right")

        status_text = Text()
        if self.state:
            status_color = self._get_status_color(self.state.status)
            status_text.append(f"Status: ", style="bold")
            status_text.append(f"{self.state.status.value.upper()}", style=f"bold {status_color}")
        else:
            status_text.append("Status: ", style="bold")
            status_text.append("PENDING", style="bold yellow")

        phase_color = self._get_phase_color(self.phase)
        phase_text = Text()
        phase_text.append("Phase: ", style="bold")
        phase_text.append(f"{self.phase.value.replace('_', ' ').upper()}", style=f"bold {phase_color}")

        header.add_row(
            Text(f"🔥 {self.experiment_name}", style="bold red"),
            phase_text,
            status_text,
        )
        header.add_row(
            Text(f"⏱️  Elapsed: {minutes:02d}:{seconds:02d}", style="dim"),
            Text(f"ID: {self.state.experiment_id if self.state else 'N/A'}", style="dim"),
            Text(f"🕒 {datetime.now().strftime('%H:%M:%S')}", style="dim"),
        )

        content = Table.grid(expand=True)
        content.add_column(ratio=1)
        content.add_column(ratio=1)

        targets_table = Table(title="🎯 Targets", show_header=True, header_style="bold magenta")
        targets_table.add_column("Name", style="cyan")
        targets_table.add_column("Type", style="blue")
        targets_table.add_column("IP", style="green")
        targets_table.add_column("Status", style="bold")

        if self.state and self.state.targets:
            for target in self.state.targets[:8]:
                target_status = "✅" if any(
                    fi.target.target_id == target.target_id and fi.status in [FaultStatus.ACTIVE, FaultStatus.ROLLED_BACK]
                    for fi in self.state.fault_instances
                ) else "⏳"
                targets_table.add_row(
                    target.name[:25],
                    target.target_type.value,
                    target.pod_ip or target.host_ip or "N/A",
                    target_status,
                )
            if len(self.state.targets) > 8:
                targets_table.add_row(f"... and {len(self.state.targets) - 8} more", "", "", "")
        else:
            targets_table.add_row("No targets discovered yet", "-", "-", "-")

        faults_table = Table(title="💥 Fault Injections", show_header=True, header_style="bold magenta")
        faults_table.add_column("Fault Type", style="cyan")
        faults_table.add_column("Target", style="blue")
        faults_table.add_column("Status", style="bold")

        if self.state and self.state.fault_instances:
            for fi in self.state.fault_instances[:8]:
                status_color = self._get_fault_status_color(fi.status)
                faults_table.add_row(
                    fi.fault_type.value.replace("_", " "),
                    fi.target.name[:20],
                    Text(fi.status.value.upper(), style=f"bold {status_color}"),
                )
            if len(self.state.fault_instances) > 8:
                faults_table.add_row(f"... and {len(self.state.fault_instances) - 8} more", "", "")
        else:
            faults_table.add_row("No faults injected yet", "-", "-")

        content.add_row(targets_table, faults_table)

        checks_grid = Table.grid(expand=True)
        checks_grid.add_column(ratio=1)
        checks_grid.add_column(ratio=1)

        pre_check_panel = self._build_check_panel("📋 Pre-Experiment Check", "pre")
        post_check_panel = self._build_check_panel("📋 Post-Experiment Check", "post")
        checks_grid.add_row(pre_check_panel, post_check_panel)

        body = Group(content, checks_grid)

        if self.error_message:
            error_panel = Panel(
                Text(f"❌ {self.error_message}", style="red"),
                title="Error",
                border_style="red",
            )
            body = Group(body, error_panel)

        layout = Layout()
        layout.split(
            Layout(header, size=3),
            Layout(body),
        )

        return Panel(
            layout,
            border_style="red",
            title="CHAOS ENGINEERING DASHBOARD",
            subtitle="Press Ctrl+C to stop and rollback",
        )

    def _build_check_panel(self, title: str, phase: str) -> Panel:
        """Build steady state check panel."""
        if not self.state:
            return Panel(Text("Waiting...", style="dim"), title=title)

        check_result = self.state.pre_check_result if phase == "pre" else self.state.post_check_result

        if not check_result:
            return Panel(Text("Not executed yet", style="dim"), title=title)

        table = Table(show_header=False, padding=0)
        table.add_column(style="cyan")
        table.add_column(justify="right")

        total = len(check_result.assertions)
        passed = sum(1 for a in check_result.assertions if a.passed)

        for assertion in check_result.assertions:
            icon = "✅" if assertion.passed else "❌"
            table.add_row(f"  {icon} {assertion.name}", "")

        summary_text = Text()
        if check_result.all_passed:
            summary_text.append(f"✓ {passed}/{total} passed", style="bold green")
        else:
            summary_text.append(f"✗ {passed}/{total} passed", style="bold red")

        return Panel(
            Group(table, summary_text),
            title=title,
            border_style="green" if check_result.all_passed else "red",
        )


async def run_experiment_with_dashboard(
    config: ExperimentConfig,
    kubeconfig: Optional[str] = None,
    docker_url: Optional[str] = None,
    db_path: Optional[str] = None,
    report_path: Optional[str] = None,
) -> ExperimentState:
    """Run experiment with live dashboard."""
    dashboard = Dashboard(config.name)
    engine = ExperimentEngine(
        config=config,
        kubeconfig=kubeconfig,
        docker_url=docker_url,
    )

    reporter = Reporter(db_path=db_path)

    def on_state_change(state: ExperimentState) -> None:
        dashboard.set_state(state)
        dashboard.set_phase(engine.phase)
        try:
            reporter.record_experiment(state)
        except Exception as e:
            dashboard.set_error(f"DB error: {e}")

    def on_fault_injected(instance: FaultInstance) -> None:
        pass

    engine.set_callbacks(
        on_state_change=on_state_change,
        on_fault_injected=on_fault_injected,
    )

    with Live(dashboard, console=console, refresh_per_second=4, screen=False):
        try:
            state = await engine.run()
            dashboard.set_state(state)
            return state
        except Exception as e:
            dashboard.set_error(str(e))
            raise
        finally:
            try:
                reporter.record_experiment(engine.state)
                report_file = reporter.generate_markdown_report(engine.state, report_path)
                console.print(f"\n📊 Report saved to: [cyan]{report_file}[/cyan]")
            except Exception as e:
                console.print(f"⚠️  Failed to generate report: {e}", style="yellow")


@click.group()
@click.option("--debug/--no-debug", default=False, help="Enable debug logging")
@click.option("--log-file", type=str, help="Path to log file")
@click.pass_context
def cli(ctx: click.Context, debug: bool, log_file: Optional[str]) -> None:
    """Chaos CLI - Distributed System Fault Injection and Chaos Testing Tool."""
    import logging
    log_level = logging.DEBUG if debug else logging.INFO
    ctx.obj = {
        "logger": setup_logger("chaos_cli", log_file=log_file, level=log_level),
        "debug": debug,
    }


@cli.command()
@click.argument("experiment_file", type=click.Path(exists=True))
@click.option("--kubeconfig", type=str, help="Path to kubeconfig file")
@click.option("--docker-url", type=str, help="Docker daemon URL")
@click.option("--db-path", type=str, help="Path to SQLite database")
@click.option("--report-path", type=str, help="Path for output report")
@click.option("--no-dashboard", is_flag=True, help="Disable live dashboard")
@click.pass_context
def run(
    ctx: click.Context,
    experiment_file: str,
    kubeconfig: Optional[str],
    docker_url: Optional[str],
    db_path: Optional[str],
    report_path: Optional[str],
    no_dashboard: bool,
) -> None:
    """Run a chaos experiment from a YAML configuration file."""
    logger = ctx.obj["logger"]

    try:
        experiment_config = load_experiment_file(experiment_file)
        logger.info(f"Loaded experiment: {experiment_config.name}")
    except Exception as e:
        logger.error(f"Failed to load experiment file: {e}")
        console.print(f"❌ Failed to load experiment file: {e}", style="red")
        sys.exit(1)

    cli_config = config_loader.merge_with_cli({})
    kubeconfig = kubeconfig or cli_config.get("k8s", {}).get("kubeconfig")
    docker_url = docker_url or cli_config.get("docker", {}).get("base_url")
    db_path = db_path or cli_config.get("database", {}).get("path")

    try:
        if no_dashboard:
            async def _run_without_dashboard():
                engine = ExperimentEngine(
                    config=experiment_config,
                    kubeconfig=kubeconfig,
                    docker_url=docker_url,
                )
                state = await engine.run()
                reporter = Reporter(db_path=db_path)
                reporter.record_and_report(state, report_path)
                return state

            state = asyncio.run(_run_without_dashboard())
        else:
            state = asyncio.run(
                run_experiment_with_dashboard(
                    config=experiment_config,
                    kubeconfig=kubeconfig,
                    docker_url=docker_url,
                    db_path=db_path,
                    report_path=report_path,
                )
            )

        if state.status in [ExperimentStatus.COMPLETED, ExperimentStatus.ROLLBACK_COMPLETED]:
            console.print(f"\n✅ Experiment completed successfully!", style="bold green")
        elif state.status == ExperimentStatus.STEADY_STATE_VIOLATED:
            console.print(f"\n⚠️  Steady state violated - system may need attention", style="bold yellow")
        else:
            console.print(f"\n❌ Experiment failed: {state.error}", style="bold red")
            sys.exit(1)

    except KeyboardInterrupt:
        console.print("\n⚠️  Interrupted by user", style="yellow")
        sys.exit(130)
    except Exception as e:
        logger.exception(f"Experiment failed: {e}")
        console.print(f"\n❌ Experiment failed: {e}", style="bold red")
        sys.exit(1)


@cli.command("list")
@click.option("--limit", type=int, default=20, help="Number of experiments to show")
@click.option("--status", type=str, help="Filter by status")
@click.option("--db-path", type=str, help="Path to SQLite database")
def list_experiments(limit: int, status: Optional[str], db_path: Optional[str]) -> None:
    """List recent chaos experiments."""
    reporter = Reporter(db_path=db_path)
    experiments = reporter.database.list_experiments(limit=limit, status=status)

    if not experiments:
        console.print("No experiments found.", style="yellow")
        return

    table = Table(title="📋 Recent Experiments")
    table.add_column("ID", style="cyan", no_wrap=True)
    table.add_column("Name", style="magenta")
    table.add_column("Status", style="bold")
    table.add_column("Started At", style="green")
    table.add_column("Duration", style="yellow")

    for exp in experiments:
        started_at = exp["started_at"]
        completed_at = exp["completed_at"]
        duration = "N/A"
        if started_at and completed_at:
            try:
                from datetime import datetime
                s = datetime.fromisoformat(started_at)
                c = datetime.fromisoformat(completed_at)
                delta = int((c - s).total_seconds())
                m, s = divmod(delta, 60)
                duration = f"{m}m{s}s"
            except Exception:
                pass

        status_style = {
            "completed": "green",
            "rollback_completed": "green",
            "steady_state_violated": "orange",
            "failed": "red",
            "rollback_failed": "red",
            "running": "blue",
        }.get(exp["status"], "white")

        table.add_row(
            exp["id"][:8] + "...",
            exp["name"],
            Text(exp["status"].upper(), style=f"bold {status_style}"),
            started_at[:19].replace("T", " ") if started_at else "N/A",
            duration,
        )

    console.print(table)


@cli.command()
@click.argument("experiment_id", type=str)
@click.option("--db-path", type=str, help="Path to SQLite database")
@click.option("--output", type=str, help="Path for output report")
def show(experiment_id: str, db_path: Optional[str], output: Optional[str]) -> None:
    """Show details of a specific experiment."""
    reporter = Reporter(db_path=db_path)

    exp = reporter.database.get_experiment(experiment_id)
    if not exp:
        console.print(f"❌ Experiment not found: {experiment_id}", style="red")
        sys.exit(1)

    faults = reporter.database.get_fault_instances(experiment_id)
    assertions = reporter.database.get_assertion_results(experiment_id)
    events = reporter.database.get_events(experiment_id)

    table = Table(title=f"📊 Experiment: {exp['name']}")
    table.add_column("Field", style="cyan")
    table.add_column("Value", style="white")

    table.add_row("ID", exp["id"])
    table.add_row("Name", exp["name"])
    table.add_row("Status", Text(exp["status"].upper(), style="bold"))
    table.add_row("Started At", exp["started_at"] or "N/A")
    table.add_row("Completed At", exp["completed_at"] or "N/A")
    if exp["error"]:
        table.add_row("Error", Text(exp["error"], style="red"))

    console.print(table)

    if faults:
        faults_table = Table(title="💥 Fault Injections")
        faults_table.add_column("Fault Type", style="cyan")
        faults_table.add_column("Target", style="blue")
        faults_table.add_column("Status", style="bold")
        faults_table.add_column("Injected At", style="green")

        for f in faults:
            faults_table.add_row(
                f["fault_type"],
                f["target_name"],
                f["status"].upper(),
                f["injected_at"] or "N/A",
            )
        console.print(faults_table)

    if assertions:
        assertions_table = Table(title="📋 Assertion Results")
        assertions_table.add_column("Phase", style="cyan")
        assertions_table.add_column("Name", style="blue")
        assertions_table.add_column("Passed", style="bold")
        assertions_table.add_column("Error", style="red")

        for a in assertions:
            passed = "✅ Yes" if a["passed"] else "❌ No"
            assertions_table.add_row(
                a["phase"],
                a["name"],
                passed,
                a["error"] or "",
            )
        console.print(assertions_table)

    if output:
        try:
            class FakeState:
                pass

            console.print(f"\n📊 Generating report to: {output}")
        except Exception as e:
            console.print(f"⚠️  Report generation failed: {e}", style="yellow")


@cli.command()
@click.option("--target-type", type=click.Choice(["k8s", "docker", "all"]), default="all")
@click.option("--selector", multiple=True, help="Label selector in key=value format")
@click.option("--kubeconfig", type=str, help="Path to kubeconfig file")
@click.option("--docker-url", type=str, help="Docker daemon URL")
def targets(
    target_type: str,
    selector: tuple,
    kubeconfig: Optional[str],
    docker_url: Optional[str],
) -> None:
    """Discover and list available targets."""
    selectors = {}
    for s in selector:
        if "=" in s:
            k, v = s.split("=", 1)
            selectors[k] = v

    all_targets: List[Target] = []

    if target_type in ["k8s", "all"]:
        try:
            k8s = K8sTargetDiscovery(kubeconfig=kubeconfig)
            if k8s.is_available():
                k8s_targets = k8s.discover_pods(label_selector=selectors if selectors else None)
                all_targets.extend(k8s_targets)
        except Exception as e:
            console.print(f"⚠️  K8s discovery failed: {e}", style="yellow")

    if target_type in ["docker", "all"]:
        try:
            docker = DockerTargetDiscovery(base_url=docker_url or "unix:///var/run/docker.sock")
            if docker.is_available():
                docker_targets = docker.discover_containers(label_selector=selectors if selectors else None)
                all_targets.extend(docker_targets)
        except Exception as e:
            console.print(f"⚠️  Docker discovery failed: {e}", style="yellow")

    if not all_targets:
        console.print("No targets found.", style="yellow")
        return

    table = Table(title="🎯 Discovered Targets")
    table.add_column("Type", style="cyan")
    table.add_column("Name", style="magenta")
    table.add_column("Namespace", style="blue")
    table.add_column("IP", style="green")
    table.add_column("Labels", style="yellow")

    for target in all_targets:
        labels_str = ", ".join([f"{k}={v}" for k, v in target.labels.items()][:3])
        if len(target.labels) > 3:
            labels_str += f" ...(+{len(target.labels) - 3})"

        table.add_row(
            target.target_type.value,
            target.name,
            target.namespace or "-",
            target.pod_ip or target.host_ip or "-",
            labels_str or "-",
        )

    console.print(table)


@cli.command()
@click.option("--experiment-id", type=str, help="Experiment ID to rollback")
@click.option("--all", is_flag=True, help="Rollback all active faults")
@click.option("--db-path", type=str, help="Path to SQLite database")
def rollback(experiment_id: Optional[str], all: bool, db_path: Optional[str]) -> None:
    """Manually rollback faults from an experiment."""
    from datetime import datetime as _dt
    from .types import FaultStatus as FS

    if not experiment_id and not all:
        console.print("❌ Please specify --experiment-id or --all", style="red")
        sys.exit(1)

    reporter = Reporter(db_path=db_path)
    coordinator = RollbackCoordinator()
    skipped = 0

    if all:
        raw_rows = reporter.database.get_active_fault_instances()
        fault_rows = [r for r in raw_rows if r["status"] in ("active", "rollback_failed")]
        if not fault_rows:
            console.print("✅ No active or rollback_failed faults found", style="green")
            return
        console.print(f"Found {len(fault_rows)} active/rollback_failed fault(s) to roll back", style="yellow")
    elif experiment_id:
        raw_rows = reporter.database.get_fault_instances(experiment_id)
        if not raw_rows:
            console.print(f"❌ No fault instances found for experiment {experiment_id}", style="red")
            sys.exit(1)
        fault_rows = []
        for r in raw_rows:
            st = r["status"]
            if st in ("active", "rollback_failed"):
                fault_rows.append(r)
            elif st in ("rolled_back",):
                skipped += 1
            elif st == "failed":
                cleanup = r.get("cleanup_commands", [])
                proc_pid = r.get("process_pid")
                if cleanup or proc_pid:
                    fault_rows.append(r)
                else:
                    skipped += 1
            else:
                skipped += 1
        if skipped:
            console.print(f"Skipped {skipped} already-rolled-back or non-residual fault(s)", style="dim")
        if not fault_rows:
            console.print(f"✅ No faults in experiment {experiment_id} require rollback", style="green")
            return
        console.print(f"Rolling back {len(fault_rows)} fault(s) from experiment {experiment_id}...")

    async def _do_rollback():
        from .types import FaultInstance as FI, Target as T, TargetType as TT, FaultStatus as FS_loc, FaultType as FT
        instances = []
        for f in fault_rows:
            target = T(
                target_id=f["target_id"],
                target_type=TT(f.get("target_type", "docker_container")),
                name=f["target_name"],
                namespace=f.get("target_namespace"),
                pid=f.get("target_pid"),
            )
            params = f.get("parameters", {})
            cleanup = f.get("cleanup_commands", [])
            fi = FI(
                instance_id=f["id"],
                fault_id=f["fault_id"],
                target=target,
                fault_type=FT(f["fault_type"]),
                parameters=params,
                status=FS_loc(f["status"]),
                process_pid=f.get("process_pid"),
                cleanup_commands=cleanup,
            )
            instances.append(fi)

        results = await coordinator.rollback_all(instances, force=True)
        return results, instances

    results, processed_instances = asyncio.run(_do_rollback())

    detail_table = Table(
        title="Rollback Detail", show_header=True, header_style="bold"
    )
    detail_table.add_column("Instance ID", max_width=12)
    detail_table.add_column("Fault Type")
    detail_table.add_column("Target")
    detail_table.add_column("Result")
    detail_table.add_column("Error", max_width=50, overflow="ellipsis")

    for inst in processed_instances:
        iid = str(inst.instance_id)[:8]
        success = results.get(str(inst.instance_id), False)
        if success:
            reporter.database.update_fault_status(
                str(inst.instance_id), FS.ROLLED_BACK,
                rolled_back_at=inst.rolled_back_at or _dt.now(),
            )
            detail_table.add_row(
                iid,
                inst.fault_type.value,
                inst.target.name,
                "[green]✅ Success[/green]",
                "",
            )
        else:
            reporter.database.update_fault_status(
                str(inst.instance_id), FS.ROLLBACK_FAILED,
                rollback_error=inst.rollback_error,
                rolled_back_at=inst.rolled_back_at or _dt.now(),
            )
            detail_table.add_row(
                iid,
                inst.fault_type.value,
                inst.target.name,
                "[red]❌ Failed[/red]",
                inst.rollback_error or "unknown",
            )

    console.print(detail_table)

    success_count = sum(1 for s in results.values() if s)
    fail_count = len(results) - success_count

    summary_table = Table(title="Rollback Summary", show_header=True, header_style="bold")
    summary_table.add_column("Status", style="bold")
    summary_table.add_column("Count", justify="right")

    summary_table.add_row("✅ Success", str(success_count), style="green")
    if fail_count > 0:
        summary_table.add_row("❌ Failed", str(fail_count), style="red")
    summary_table.add_row("Total (processed)", str(len(results)), style="bold")
    if skipped:
        summary_table.add_row("Skipped (no-op)", str(skipped), style="dim")

    console.print(summary_table)

    if fail_count > 0:
        console.print(
            f"⚠️  {fail_count} fault(s) failed to roll back. Check detail table above.",
            style="red",
        )
        sys.exit(1)
    else:
        console.print(f"✅ All {success_count} fault(s) rolled back successfully", style="green")


@cli.command()
def init() -> None:
    """Initialize chaos CLI configuration and create example files."""
    config_dir = Path.home() / ".chaos"
    config_dir.mkdir(parents=True, exist_ok=True)

    config_file = config_dir / "config.yaml"
    if not config_file.exists():
        default_config = """# Chaos CLI Configuration
database:
  path: ~/.chaos/experiments.db

heartbeat:
  path: ~/.chaos/heartbeat
  interval: 10

defaults:
  duration: 300
  timeout: 300
  auto_rollback: true
  execution_mode: serial
  max_parallel: 1

k8s:
  kubeconfig: ~/.kube/config
  context: null

docker:
  base_url: unix:///var/run/docker.sock
"""
        with open(config_file, "w") as f:
            f.write(default_config)
        console.print(f"✅ Created config: {config_file}", style="green")
    else:
        console.print(f"ℹ️  Config already exists: {config_file}", style="blue")

    examples_dir = Path.cwd() / "examples"
    examples_dir.mkdir(exist_ok=True)

    console.print("\n📁 Example experiment files can be created in the examples directory.")
    console.print("Run 'chaos run examples/your-experiment.yaml' to start an experiment.")


def main() -> None:
    """Entry point for the chaos CLI."""
    cli()


if __name__ == "__main__":
    main()
