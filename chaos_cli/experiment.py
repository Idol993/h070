"""Experiment orchestration engine with state machine implementation."""
from __future__ import annotations

import asyncio
import json
import os
import signal
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .config import expand_path
from .faults.base import BaseFaultInjector
from .faults.http_fault import HTTPFaultInjector
from .faults.network import NetworkFaultInjector
from .faults.resource import ResourceFaultInjector
from .logger import get_logger
from .rollback import RollbackCoordinator
from .steady_state import SteadyStateValidator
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
    SteadyStateCheckResult,
    Target,
)
from .utils import (
    filter_targets,
    write_heartbeat,
)

logger = get_logger(__name__)


class ExperimentPhase(str, Enum):
    """Phases of an experiment lifecycle."""
    INIT = "init"
    TARGET_DISCOVERY = "target_discovery"
    PRE_CHECK = "pre_check"
    FAULT_INJECTION = "fault_injection"
    FAULT_ACTIVE = "fault_active"
    POST_CHECK = "post_check"
    ROLLBACK = "rollback"
    COMPLETED = "completed"
    FAILED = "failed"


class ExperimentEngine:
    """Orchestrates chaos experiments with state machine.

    State transitions:
    PENDING -> RUNNING(target_discovery) -> RUNNING(pre_check)
        -> RUNNING(fault_injection) -> RUNNING(fault_active)
        -> RUNNING(post_check) -> (ROLLBACK_IN_PROGRESS) -> COMPLETED
    On failure or timeout: -> ROLLBACK_IN_PROGRESS -> ROLLBACK_COMPLETED/ROLLBACK_FAILED
    """

    def __init__(
        self,
        config: ExperimentConfig,
        kubeconfig: Optional[str] = None,
        docker_url: Optional[str] = None,
        heartbeat_path: Optional[str] = None,
    ) -> None:
        self.config = config
        self.state = ExperimentState(config=config)
        self.phase = ExperimentPhase.INIT

        self.k8s_discovery = K8sTargetDiscovery(kubeconfig=kubeconfig)
        self.docker_discovery = DockerTargetDiscovery(base_url=docker_url or "unix:///var/run/docker.sock")
        self.steady_state_validator = SteadyStateValidator()
        self.rollback_coordinator = RollbackCoordinator(max_parallel=config.max_parallel)

        self._injectors: Dict[FaultType, BaseFaultInjector] = {}
        self._init_injectors()

        self.heartbeat_path = expand_path(
            heartbeat_path or "~/.chaos/heartbeat"
        )
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._fault_active_event = asyncio.Event()

        self._on_state_change: Optional[Callable[[ExperimentState], None]] = None
        self._on_fault_injected: Optional[Callable[[FaultInstance], None]] = None

    def _init_injectors(self) -> None:
        """Initialize all fault injectors."""
        network_injector = NetworkFaultInjector()
        resource_injector = ResourceFaultInjector()
        http_injector = HTTPFaultInjector()

        self._injectors[FaultType.NETWORK_LATENCY] = network_injector
        self._injectors[FaultType.NETWORK_LOSS] = network_injector
        self._injectors[FaultType.NETWORK_BANDWIDTH] = network_injector
        self._injectors[FaultType.CPU_STRESS] = resource_injector
        self._injectors[FaultType.MEMORY_STRESS] = resource_injector
        self._injectors[FaultType.DISK_IO_STRESS] = resource_injector
        self._injectors[FaultType.HTTP_FAULT] = http_injector

    def set_callbacks(
        self,
        on_state_change: Optional[Callable[[ExperimentState], None]] = None,
        on_fault_injected: Optional[Callable[[FaultInstance], None]] = None,
    ) -> None:
        """Set progress callback functions."""
        self._on_state_change = on_state_change
        self._on_fault_injected = on_fault_injected

    def _notify_state_change(self) -> None:
        """Notify callback of state change."""
        if self._on_state_change:
            self._on_state_change(self.state)

    async def run(self) -> ExperimentState:
        """Run the complete experiment."""
        self.state.status = ExperimentStatus.RUNNING
        self.state.started_at = datetime.now()
        self.state.add_event("experiment_start", "Experiment started")

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self._handle_signal)

        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

        try:
            await self._run_phase(ExperimentPhase.TARGET_DISCOVERY, self._phase_target_discovery)
            await self._run_phase(ExperimentPhase.PRE_CHECK, self._phase_pre_check)

            if self.config.steady_state_assertions and not self.state.pre_check_result.all_passed:
                raise RuntimeError("Pre-check failed - steady state violated before experiment")

            await self._run_phase(ExperimentPhase.FAULT_INJECTION, self._phase_fault_injection)

            max_duration = max(f.duration for f in self.config.faults) if self.config.faults else 300
            await self._run_phase(
                ExperimentPhase.FAULT_ACTIVE,
                lambda: self._phase_fault_active(max_duration),
            )

            await self._run_phase(ExperimentPhase.POST_CHECK, self._phase_post_check)

            if self.config.auto_rollback or self._is_steady_state_violated():
                await self._run_phase(ExperimentPhase.ROLLBACK, self._phase_rollback)

            self._finalize_status()
            await self._run_phase(ExperimentPhase.COMPLETED, self._phase_completed)

        except Exception as e:
            logger.exception(f"Experiment failed: {e}")
            self.state.error = str(e)
            self.state.status = ExperimentStatus.FAILED
            self.state.add_event("experiment_failed", f"Experiment failed: {e}")

            if self.config.auto_rollback:
                try:
                    await self._run_phase(ExperimentPhase.ROLLBACK, self._phase_rollback)
                except Exception as rb_e:
                    logger.exception(f"Rollback also failed: {rb_e}")
                    self.state.status = ExperimentStatus.ROLLBACK_FAILED

        finally:
            self._stop_event.set()
            if self._heartbeat_task:
                self._heartbeat_task.cancel()
                try:
                    await self._heartbeat_task
                except asyncio.CancelledError:
                    pass

            self.steady_state_validator.close()
            self.state.completed_at = datetime.now()
            self._notify_state_change()

        return self.state

    async def _run_phase(self, phase: ExperimentPhase, func: Callable) -> None:
        """Run a phase and update state."""
        self.phase = phase
        self.state.add_event("phase_start", f"Starting phase: {phase.value}")
        logger.info(f"Starting phase: {phase.value}")
        self._notify_state_change()
        try:
            await func()
            self.state.add_event("phase_complete", f"Completed phase: {phase.value}")
            logger.info(f"Completed phase: {phase.value}")
        except Exception as e:
            self.state.add_event("phase_failed", f"Phase {phase.value} failed: {e}")
            logger.error(f"Phase {phase.value} failed: {e}")
            raise

    async def _heartbeat_loop(self) -> None:
        """Periodic heartbeat for process monitoring."""
        interval = 10
        while not self._stop_event.is_set():
            try:
                heartbeat_data = {
                    "experiment_id": str(self.state.experiment_id),
                    "status": self.state.status.value,
                    "phase": self.phase.value,
                    "timestamp": datetime.now().isoformat(),
                    "fault_instances": [
                        {
                            "instance_id": str(fi.instance_id),
                            "fault_type": fi.fault_type.value,
                            "status": fi.status.value,
                            "target_name": fi.target.name,
                            "process_pid": fi.process_pid,
                        }
                        for fi in self.state.fault_instances
                    ],
                    "cleanup_commands": [
                        cmd
                        for fi in self.state.fault_instances
                        for cmd in fi.cleanup_commands
                    ],
                }
                write_heartbeat(self.heartbeat_path, heartbeat_data)
            except Exception as e:
                logger.debug(f"Heartbeat write failed: {e}")

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    def _handle_signal(self) -> None:
        """Handle termination signals."""
        logger.warning("Received termination signal, initiating graceful shutdown")
        self._stop_event.set()
        self.state.add_event("signal_received", "Termination signal received")

    _SELECTOR_SYSTEM_KEYS = frozenset(["type", "namespace", "deployment", "name"])

    async def _phase_target_discovery(self) -> None:
        """Discover targets based on selectors."""
        all_targets: List[Target] = []

        for fault_config in self.config.faults:
            selectors = fault_config.target_selectors
            target_type = selectors.get("type", "k8s_pod")
            label_selectors = {
                k: v for k, v in selectors.items()
                if k not in self._SELECTOR_SYSTEM_KEYS
            }

            try:
                if target_type == "k8s_pod" and self.k8s_discovery.is_available():
                    namespace = selectors.get("namespace")
                    deployment = selectors.get("deployment")
                    if deployment and namespace:
                        targets = self.k8s_discovery.discover_deployment_pods(
                            deployment_name=deployment,
                            namespace=namespace,
                        )
                    elif namespace:
                        targets = self.k8s_discovery.discover_pods(
                            namespace=namespace,
                            label_selector=label_selectors if label_selectors else None,
                        )
                    else:
                        targets = self.k8s_discovery.discover_pods(
                            label_selector=label_selectors if label_selectors else None,
                        )
                    targets = self.k8s_discovery.enrich_with_pids(targets)
                elif target_type == "docker_container" and self.docker_discovery.is_available():
                    targets = self.docker_discovery.discover_containers(
                        label_selector=label_selectors if label_selectors else None,
                    )
                    targets = self.docker_discovery.enrich_with_pids(targets)
                else:
                    logger.warning(f"Target type {target_type} not available, skipping")
                    targets = []

                filtered = filter_targets(targets, label_selectors, 1.0)
                all_targets.extend(filtered)

                self.state.add_event(
                    "targets_discovered",
                    f"Discovered {len(filtered)} targets for fault {fault_config.fault_type}",
                    target_count=len(filtered),
                    fault_type=fault_config.fault_type.value,
                )

            except Exception as e:
                logger.error(f"Target discovery failed: {e}")
                raise

        seen_ids = set()
        unique_targets: List[Target] = []
        for t in all_targets:
            if t.target_id not in seen_ids:
                seen_ids.add(t.target_id)
                unique_targets.append(t)

        self.state.targets = unique_targets
        logger.info(f"Total unique targets: {len(unique_targets)}")

    async def _phase_pre_check(self) -> None:
        """Run pre-experiment steady state check."""
        if not self.config.steady_state_assertions:
            logger.info("No steady state assertions defined, skipping pre-check")
            return

        result = self.steady_state_validator.validate(
            self.config.steady_state_assertions,
            phase="pre",
        )
        self.state.pre_check_result = result
        self._notify_state_change()

    async def _phase_fault_injection(self) -> None:
        """Inject faults on targets."""
        if self.config.execution_mode == "parallel":
            await self._inject_faults_parallel()
        else:
            await self._inject_faults_serial()

    async def _inject_faults_serial(self) -> None:
        """Inject faults one after another."""
        for fault_config in self.config.faults:
            if self._stop_event.is_set():
                break

            instances = await self._inject_single_fault(fault_config)
            self.state.fault_instances.extend(instances)
            self._notify_state_change()

    async def _inject_faults_parallel(self) -> None:
        """Inject faults in parallel."""
        semaphore = asyncio.Semaphore(self.config.max_parallel)

        async def _inject_with_semaphore(fault_config: FaultConfig) -> List[FaultInstance]:
            async with semaphore:
                if self._stop_event.is_set():
                    return []
                return await self._inject_single_fault(fault_config)

        tasks = [_inject_with_semaphore(fc) for fc in self.config.faults]
        results = await asyncio.gather(*tasks)

        for instances in results:
            self.state.fault_instances.extend(instances)
        self._notify_state_change()

    async def _inject_single_fault(
        self,
        fault_config: FaultConfig,
    ) -> List[FaultInstance]:
        """Inject a single fault type on selected targets."""
        injector = self._injectors.get(fault_config.fault_type)
        if not injector:
            raise ValueError(f"No injector for fault type: {fault_config.fault_type}")

        selectors = fault_config.target_selectors
        expected_type = selectors.get("type")
        expected_namespace = selectors.get("namespace")

        scope_filtered = []
        for t in self.state.targets:
            if expected_type and t.target_type.value != expected_type:
                continue
            if expected_namespace and t.namespace != expected_namespace:
                continue
            scope_filtered.append(t)

        label_selectors = {
            k: v for k, v in fault_config.target_selectors.items()
            if k not in self._SELECTOR_SYSTEM_KEYS
        }
        targets = filter_targets(
            scope_filtered,
            label_selectors,
            fault_config.target_ratio,
        )

        if not targets:
            logger.warning(f"No targets selected for fault {fault_config.fault_type}")
            return []

        logger.info(
            f"Injecting {fault_config.fault_type} on {len(targets)} targets: "
            f"{[t.name for t in targets]}"
        )

        params = dict(fault_config.parameters)
        params["fault_type"] = fault_config.fault_type
        params["duration"] = fault_config.duration

        instances: List[FaultInstance] = []
        semaphore = asyncio.Semaphore(min(4, len(targets)))

        async def _inject_on_target(target: Target) -> FaultInstance:
            async with semaphore:
                instance = await injector.inject(target, params)
                if self._on_fault_injected:
                    self._on_fault_injected(instance)
                return instance

        tasks = [_inject_on_target(target) for target in targets]
        instances = await asyncio.gather(*tasks)

        failed_count = sum(1 for inst in instances if inst.status == FaultStatus.FAILED)
        if failed_count > 0:
            logger.warning(f"{failed_count}/{len(instances)} fault injections failed")

        self.state.add_event(
            "fault_injected",
            f"Injected {fault_config.fault_type} on {len(instances) - failed_count}/{len(instances)} targets",
            fault_type=fault_config.fault_type.value,
            successful=len(instances) - failed_count,
            failed=failed_count,
        )

        return instances

    async def _phase_fault_active(self, duration: int) -> None:
        """Keep faults active for the specified duration."""
        logger.info(f"Keeping faults active for {duration}s")

        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=duration)
            logger.info("Fault active period interrupted by stop event")
        except asyncio.TimeoutError:
            logger.info("Fault active period completed normally")

    async def _phase_post_check(self) -> None:
        """Run post-experiment steady state check."""
        if not self.config.steady_state_assertions:
            logger.info("No steady state assertions defined, skipping post-check")
            return

        result = self.steady_state_validator.validate(
            self.config.steady_state_assertions,
            phase="post",
        )
        self.state.post_check_result = result
        self._notify_state_change()

        if not result.all_passed:
            self.state.status = ExperimentStatus.STEADY_STATE_VIOLATED
            self.state.add_event(
                "steady_state_violated",
                "Post-check detected steady state violation",
                failed_assertions=[
                    a.name for a in result.assertions if not a.passed
                ],
            )

    async def _phase_rollback(self) -> None:
        """Rollback all injected faults."""
        self.state.status = ExperimentStatus.ROLLBACK_IN_PROGRESS
        self._notify_state_change()

        if not self.state.fault_instances:
            logger.info("No fault instances to rollback")
            self.state.status = ExperimentStatus.ROLLBACK_COMPLETED
            return

        def _on_progress(instance: FaultInstance, success: bool, error: Optional[str]) -> None:
            self.state.add_event(
                "rollback_progress",
                f"Rollback {'succeeded' if success else 'failed'} for {instance.target.name}",
                instance_id=str(instance.instance_id),
                success=success,
                error=error,
            )
            self._notify_state_change()

        results = await self.rollback_coordinator.rollback_all(
            self.state.fault_instances,
            on_progress=_on_progress,
        )

        success_count = sum(1 for s in results.values() if s)
        total = len(results)

        if success_count == total:
            self.state.status = ExperimentStatus.ROLLBACK_COMPLETED
            self.state.add_event(
                "rollback_complete",
                f"Successfully rolled back all {total} fault instances",
            )
        else:
            self.state.status = ExperimentStatus.ROLLBACK_FAILED
            self.state.add_event(
                "rollback_partial",
                f"Rollback partially completed: {success_count}/{total}",
                failed_instances=[
                    iid for iid, success in results.items() if not success
                ],
            )

        script_path = Path.home() / ".chaos" / f"rollback_{self.state.experiment_id}.sh"
        script_path.parent.mkdir(parents=True, exist_ok=True)
        with open(script_path, "w") as f:
            f.write(self.rollback_coordinator.generate_rollback_script(self.state.fault_instances))
        os.chmod(script_path, 0o755)
        self.state.add_event("rollback_script", f"Rollback script saved to {script_path}")

    async def _phase_completed(self) -> None:
        """Finalize the experiment."""
        if self.state.status not in [
            ExperimentStatus.ROLLBACK_COMPLETED,
            ExperimentStatus.ROLLBACK_FAILED,
        ]:
            if self._is_steady_state_violated():
                self.state.status = ExperimentStatus.STEADY_STATE_VIOLATED
            elif self.state.status == ExperimentStatus.RUNNING:
                self.state.status = ExperimentStatus.COMPLETED

        self.state.add_event("experiment_end", "Experiment finished")

    def _is_steady_state_violated(self) -> bool:
        """Check if steady state was violated."""
        if self.state.post_check_result and not self.state.post_check_result.all_passed:
            return True
        return False

    def _finalize_status(self) -> None:
        """Finalize experiment status based on results."""
        if self.state.status == ExperimentStatus.RUNNING:
            if self._is_steady_state_violated():
                self.state.status = ExperimentStatus.STEADY_STATE_VIOLATED
            else:
                self.state.status = ExperimentStatus.COMPLETED

    async def stop(self) -> None:
        """Stop the experiment and initiate rollback."""
        logger.info("Stop requested, initiating rollback")
        self._stop_event.set()
        if self.state.fault_instances and self.state.status in [
            ExperimentStatus.RUNNING,
            ExperimentStatus.FAULT_INJECTION,
        ]:
            await self._phase_rollback()
