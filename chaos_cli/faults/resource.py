"""Resource fault injection: CPU, memory, and disk IO stress using stress-ng."""
from __future__ import annotations

import os
import signal
from datetime import datetime
from typing import Any, Dict, List

from ..logger import get_logger
from ..types import FaultInstance, FaultStatus, FaultType, Target
from ..utils import (
    check_command_available,
    get_target_pid,
    run_command_async,
    run_shell_command_async,
    start_background_process,
    stop_process,
)
from .base import BaseFaultInjector

logger = get_logger(__name__)


class ResourceFaultInjector(BaseFaultInjector):
    """Injects resource stress faults using stress-ng."""

    def __init__(self) -> None:
        self._check_prerequisites()

    def _check_prerequisites(self) -> None:
        """Check if stress-ng is available."""
        if not check_command_available("stress-ng"):
            logger.warning(
                "stress-ng not found. Resource stress faults may not work correctly."
            )

    def _build_cpu_stress_cmd(self, parameters: Dict[str, Any]) -> List[str]:
        """Build stress-ng command for CPU stress."""
        cpu_cores = parameters.get("cpu_cores", 1)
        load_percent = parameters.get("load_percent", 100)

        cmd = ["stress-ng", "--cpu", str(cpu_cores)]
        if load_percent < 100:
            cmd.extend(["--cpu-load", str(load_percent)])
        cmd.extend(["--cpu-method", "all"])
        return cmd

    def _build_memory_stress_cmd(self, parameters: Dict[str, Any]) -> List[str]:
        """Build stress-ng command for memory stress."""
        memory_mb = parameters.get("memory_mb", 1024)
        workers = parameters.get("workers", 1)

        cmd = [
            "stress-ng",
            "--vm", str(workers),
            "--vm-bytes", f"{memory_mb}M",
            "--vm-keep",
        ]
        return cmd

    def _build_disk_io_stress_cmd(self, parameters: Dict[str, Any]) -> List[str]:
        """Build stress-ng command for disk IO stress."""
        cmd = ["stress-ng"]

        read_iops = parameters.get("read_iops")
        write_iops = parameters.get("write_iops")
        read_throughput = parameters.get("read_throughput_mbps")
        write_throughput = parameters.get("write_throughput_mbps")
        workers = parameters.get("workers", 1)
        temp_dir = parameters.get("temp_dir", "/tmp")

        if read_iops or write_iops:
            cmd.extend(["--io", str(workers)])
            if read_iops:
                cmd.extend(["--iops", str(read_iops)])

        if read_throughput or write_throughput:
            cmd.extend(["--hdd", str(workers)])
            if write_throughput:
                cmd.extend(["--hdd-bytes", f"{write_throughput}M"])
            cmd.extend(["--temp-path", temp_dir])

        return cmd

    async def inject(
        self,
        target: Target,
        parameters: Dict[str, Any],
    ) -> FaultInstance:
        """Inject resource stress fault on the target."""
        fault_type = parameters.get("fault_type", FaultType.CPU_STRESS)
        instance = self._create_instance(target, fault_type, parameters)
        instance.status = FaultStatus.INJECTING

        pid_ns = get_target_pid(target)

        try:
            if fault_type == FaultType.CPU_STRESS:
                cmd = self._build_cpu_stress_cmd(parameters)
            elif fault_type == FaultType.MEMORY_STRESS:
                cmd = self._build_memory_stress_cmd(parameters)
            elif fault_type == FaultType.DISK_IO_STRESS:
                cmd = self._build_disk_io_stress_cmd(parameters)
            else:
                raise ValueError(f"Unsupported resource fault type: {fault_type}")

            duration = parameters.get("duration", 300)
            cmd.extend(["--timeout", str(duration)])

            logger.debug(f"Starting stress-ng with command: {' '.join(cmd)}")

            proc, log_file = start_background_process(cmd, pid_namespace=pid_ns)
            instance.process_pid = proc.pid
            instance.parameters["log_file"] = log_file

            code, stdout, stderr = await run_command_async(
                ["sleep", "2"],
                pid_namespace=pid_ns,
                timeout=5,
            )

            if proc.poll() is not None:
                rc = proc.returncode
                stderr_out = ""
                try:
                    with open(log_file, "r") as f:
                        stderr_out = f.read()
                except Exception:
                    pass
                instance.status = FaultStatus.FAILED
                instance.error = f"stress-ng failed to start (rc={rc}): {stderr_out}"
                logger.error(f"stress-ng failed to start: {instance.error}")
                return instance

            instance.status = FaultStatus.ACTIVE
            instance.injected_at = datetime.now()
            instance.cleanup_commands = [
                f"kill -TERM {proc.pid} 2>/dev/null || true",
                f"kill -KILL {proc.pid} 2>/dev/null || true",
            ]
            logger.info(
                f"Successfully injected {fault_type} on {target.name} "
                f"(pid={proc.pid}, params={parameters})"
            )
            return instance

        except Exception as e:
            instance.status = FaultStatus.FAILED
            instance.error = str(e)
            logger.exception(f"Exception during resource fault injection: {e}")
            return instance

    async def rollback(self, instance: FaultInstance) -> bool:
        """Rollback resource stress fault by killing the stress-ng process."""
        if instance.status == FaultStatus.ROLLED_BACK:
            logger.info(f"Fault already rolled back: {instance.instance_id}")
            return True

        instance.status = FaultStatus.ROLLING_BACK
        pid_ns = get_target_pid(instance.target)
        errors: List[str] = []

        try:
            if instance.process_pid:
                stopped = stop_process(instance.process_pid, signal.SIGTERM)
                if not stopped:
                    stopped = stop_process(instance.process_pid, signal.SIGKILL)
                if not stopped:
                    try:
                        import os as _os
                        _os.kill(instance.process_pid, 0)
                        errors.append(
                            f"stress-ng process {instance.process_pid} still running after kill"
                        )
                    except (ProcessLookupError, PermissionError, OSError):
                        pass
                logger.info(f"Killed stress-ng process {instance.process_pid}: {stopped}")

            for cleanup_cmd in reversed(instance.cleanup_commands):
                code, _, stderr = await run_shell_command_async(
                    cleanup_cmd,
                    pid_namespace=pid_ns,
                    timeout=10,
                )
                if code != 0:
                    logger.debug(f"Cleanup command: {cleanup_cmd}: {stderr}")

            temp_dir = instance.parameters.get("temp_dir")
            if temp_dir and instance.fault_type == FaultType.DISK_IO_STRESS:
                cleanup_cmd = ["rm", "-rf", f"{temp_dir}/stress-ng*"]
                await run_command_async(cleanup_cmd, pid_namespace=pid_ns, timeout=10)

            if errors:
                instance.status = FaultStatus.ROLLBACK_FAILED
                instance.rollback_error = "; ".join(errors)
                logger.error(
                    f"Resource fault rollback verification failed for "
                    f"{instance.instance_id}: " + "; ".join(errors)
                )
                return False

            instance.status = FaultStatus.ROLLED_BACK
            instance.rolled_back_at = datetime.now()
            logger.info(f"Successfully rolled back resource fault: {instance.instance_id}")
            return True

        except Exception as e:
            instance.status = FaultStatus.ROLLBACK_FAILED
            instance.rollback_error = str(e)
            logger.exception(f"Exception during resource fault rollback: {e}")
            return False

    def get_rollback_commands(self, instance: FaultInstance) -> List[str]:
        """Get commands to rollback this fault."""
        cmds = []
        if instance.process_pid:
            cmds.append(f"kill -TERM {instance.process_pid} 2>/dev/null || true")
            cmds.append(f"kill -KILL {instance.process_pid} 2>/dev/null || true")
        cmds.extend(reversed(instance.cleanup_commands))
        return cmds

    def is_active(self, instance: FaultInstance) -> bool:
        """Check if the stress process is still running."""
        if instance.status != FaultStatus.ACTIVE:
            return False

        if not instance.process_pid:
            return False

        try:
            os.kill(instance.process_pid, 0)
            return True
        except (ProcessLookupError, PermissionError):
            return False
