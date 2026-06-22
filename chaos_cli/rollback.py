"""Rollback coordinator for managing fault rollback operations."""
from __future__ import annotations

import asyncio
from typing import Callable, Dict, List, Optional

from .faults.base import BaseFaultInjector
from .faults.http_fault import HTTPFaultInjector
from .faults.network import NetworkFaultInjector
from .faults.resource import ResourceFaultInjector
from .logger import get_logger
from .types import FaultInstance, FaultStatus, FaultType

logger = get_logger(__name__)


class RollbackCoordinator:
    """Coordinates rollback of multiple fault instances.

    Guarantees:
    1. Idempotent - calling rollback multiple times is safe
    2. All-or-nothing - best effort to rollback all instances
    3. Orderly - rollback in reverse order of injection
    4. Resilient - individual failures don't stop the whole process
    """

    def __init__(self, max_parallel: int = 4) -> None:
        self.max_parallel = max_parallel
        self._injectors: Dict[FaultType, BaseFaultInjector] = {}
        self._init_injectors()
        self._rollback_history: Dict[str, bool] = {}

    def _init_injectors(self) -> None:
        """Initialize fault injectors."""
        self._injectors[FaultType.NETWORK_LATENCY] = NetworkFaultInjector()
        self._injectors[FaultType.NETWORK_LOSS] = NetworkFaultInjector()
        self._injectors[FaultType.NETWORK_BANDWIDTH] = NetworkFaultInjector()
        self._injectors[FaultType.CPU_STRESS] = ResourceFaultInjector()
        self._injectors[FaultType.MEMORY_STRESS] = ResourceFaultInjector()
        self._injectors[FaultType.DISK_IO_STRESS] = ResourceFaultInjector()
        self._injectors[FaultType.HTTP_FAULT] = HTTPFaultInjector()

    def get_injector(self, fault_type: FaultType) -> Optional[BaseFaultInjector]:
        """Get the appropriate injector for a fault type."""
        return self._injectors.get(fault_type)

    async def rollback_all(
        self,
        instances: List[FaultInstance],
        force: bool = False,
        on_progress: Optional[Callable[[FaultInstance, bool, Optional[str]], None]] = None,
    ) -> Dict[str, bool]:
        """Rollback all fault instances.

        Args:
            instances: List of fault instances to rollback
            force: If True, attempt rollback even if already rolled back
            on_progress: Optional callback for progress updates

        Returns:
            Dict mapping instance_id to success status
        """
        results: Dict[str, bool] = {}
        reversed_instances = list(reversed(instances))

        logger.info(f"Starting rollback of {len(reversed_instances)} fault instances")

        semaphore = asyncio.Semaphore(self.max_parallel)

        async def _rollback_one(instance: FaultInstance) -> bool:
            async with semaphore:
                instance_id = str(instance.instance_id)

                if not force and instance.status == FaultStatus.ROLLED_BACK:
                    logger.debug(f"Instance {instance_id} already rolled back, skipping")
                    results[instance_id] = True
                    if on_progress:
                        on_progress(instance, True, "Already rolled back")
                    return True

                if instance_id in self._rollback_history and not force:
                    logger.debug(f"Instance {instance_id} rollback already attempted, skipping")
                    results[instance_id] = self._rollback_history[instance_id]
                    return self._rollback_history[instance_id]

                if not instance.cleanup_commands and instance.process_pid is None:
                    error = (
                        "No cleanup commands or process PID available; "
                        "cannot remediate this fault automatically"
                    )
                    logger.error(f"Instance {instance_id}: {error}")
                    instance.status = FaultStatus.ROLLBACK_FAILED
                    instance.rollback_error = error
                    results[instance_id] = False
                    self._rollback_history[instance_id] = False
                    if on_progress:
                        on_progress(instance, False, error)
                    return False

                injector = self.get_injector(instance.fault_type)
                if not injector:
                    error = f"No injector found for fault type: {instance.fault_type}"
                    logger.error(error)
                    results[instance_id] = False
                    self._rollback_history[instance_id] = False
                    if on_progress:
                        on_progress(instance, False, error)
                    return False

                success = await self._safe_rollback(injector, instance)
                results[instance_id] = success
                self._rollback_history[instance_id] = success

                if on_progress:
                    on_progress(
                        instance,
                        success,
                        instance.rollback_error if not success else None,
                    )

                return success

        tasks = [_rollback_one(instance) for instance in reversed_instances]
        await asyncio.gather(*tasks)

        success_count = sum(1 for s in results.values() if s)
        logger.info(
            f"Rollback completed: {success_count}/{len(results)} instances successful"
        )

        return results

    async def _safe_rollback(
        self,
        injector: BaseFaultInjector,
        instance: FaultInstance,
        max_attempts: int = 3,
    ) -> bool:
        """Safely rollback a fault instance with retries."""
        instance_id = str(instance.instance_id)
        last_error = None

        for attempt in range(max_attempts):
            try:
                logger.debug(
                    f"Rolling back instance {instance_id} (attempt {attempt + 1}/{max_attempts})"
                )
                success = await injector.rollback(instance)
                if success:
                    logger.info(f"Successfully rolled back instance {instance_id}")
                    return True
                last_error = instance.rollback_error or "Unknown rollback failure"
            except Exception as e:
                last_error = str(e)
                logger.exception(f"Exception during rollback of {instance_id}: {e}")

            if attempt < max_attempts - 1:
                await asyncio.sleep(1 * (attempt + 1))

        logger.error(
            f"Failed to rollback instance {instance_id} after {max_attempts} attempts: {last_error}"
        )

        has_cleanup = bool(instance.cleanup_commands)
        has_process = instance.process_pid is not None

        if not has_cleanup and not has_process:
            instance.status = FaultStatus.ROLLBACK_FAILED
            instance.rollback_error = (
                "No cleanup commands or process PID available; "
                "cannot remediate this fault automatically. "
                f"Original error: {last_error}"
            )
            return False

        if has_cleanup:
            logger.info(f"Attempting manual cleanup commands for {instance_id}")
            cleanup_ok = await self._execute_cleanup_commands(instance)
            if cleanup_ok:
                instance.status = FaultStatus.ROLLED_BACK
                logger.info(f"Manual cleanup succeeded for {instance_id}")
                return True
            else:
                instance.status = FaultStatus.ROLLBACK_FAILED
                instance.rollback_error = (
                    f"All cleanup commands failed for {instance_id}. "
                    f"Original error: {last_error}"
                )
                return False

        instance.status = FaultStatus.ROLLBACK_FAILED
        instance.rollback_error = last_error
        return False

    async def _execute_cleanup_commands(self, instance: FaultInstance) -> bool:
        """Execute raw cleanup commands for an instance.

        Returns True if at least one command executed successfully,
        False if every command failed or no commands exist.
        """
        from .utils import run_shell_command_async, get_target_pid

        if not instance.cleanup_commands:
            return False

        pid_ns = get_target_pid(instance.target)
        any_success = False

        for cmd in reversed(instance.cleanup_commands):
            try:
                code, _, stderr = await run_shell_command_async(
                    cmd,
                    pid_namespace=pid_ns,
                    timeout=15,
                )
                if code == 0:
                    any_success = True
                else:
                    logger.debug(f"Cleanup command '{cmd}' returned {code}: {stderr}")
            except Exception as e:
                logger.debug(f"Cleanup command '{cmd}' exception: {e}")

        return any_success

    async def emergency_rollback(
        self,
        instances: List[FaultInstance],
    ) -> Dict[str, bool]:
        """Emergency rollback - fast and aggressive.

        Uses parallel execution and direct command execution for speed.
        """
        logger.warning("EMERGENCY ROLLBACK INITIATED")

        from .utils import run_shell_command_async, get_target_pid, stop_process

        results: Dict[str, bool] = {}

        async def _emergency_rollback_one(instance: FaultInstance) -> bool:
            instance_id = str(instance.instance_id)
            pid_ns = get_target_pid(instance.target)
            success = False

            if instance.process_pid:
                try:
                    stop_process(instance.process_pid)
                except Exception:
                    pass

            for cmd in reversed(instance.cleanup_commands):
                try:
                    await run_shell_command_async(
                        cmd,
                        pid_namespace=pid_ns,
                        timeout=5,
                    )
                except Exception:
                    pass

            injector = self.get_injector(instance.fault_type)
            if injector:
                try:
                    success = await injector.rollback(instance)
                except Exception:
                    pass

            results[instance_id] = success
            return success

        tasks = [_emergency_rollback_one(instance) for instance in instances]
        await asyncio.gather(*tasks, return_exceptions=True)

        return results

    def generate_rollback_script(
        self,
        instances: List[FaultInstance],
    ) -> str:
        """Generate a shell script that can rollback all instances independently.

        This is useful for watchdog/systemd fallback rollback.
        """
        script_lines = [
            "#!/bin/bash",
            "# Auto-generated chaos rollback script",
            "# This script rolls back all faults from a failed experiment",
            "",
            "set +e",
            "",
            'echo "Starting chaos rollback..."',
            "",
        ]

        for instance in reversed(instances):
            instance_id = str(instance.instance_id)
            script_lines.append(f"# Fault instance: {instance_id}")
            script_lines.append(f"# Type: {instance.fault_type}")
            script_lines.append(f"# Target: {instance.target.name}")

            if instance.process_pid:
                script_lines.append(f"kill -TERM {instance.process_pid} 2>/dev/null")
                script_lines.append(f"sleep 1")
                script_lines.append(f"kill -KILL {instance.process_pid} 2>/dev/null")

            for cmd in reversed(instance.cleanup_commands):
                script_lines.append(cmd)

            script_lines.append("")

        script_lines.append('echo "Rollback complete"')
        script_lines.append("exit 0")

        return "\n".join(script_lines)

    def is_rolled_back(self, instance: FaultInstance) -> bool:
        """Check if an instance has been rolled back."""
        if instance.status == FaultStatus.ROLLED_BACK:
            return True
        instance_id = str(instance.instance_id)
        return self._rollback_history.get(instance_id, False)

    def reset(self) -> None:
        """Reset rollback history."""
        self._rollback_history.clear()
