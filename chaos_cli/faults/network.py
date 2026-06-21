"""Network fault injection using Linux tc (traffic control) and iptables."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from ..logger import get_logger
from ..types import FaultInstance, FaultStatus, FaultType, Target
from ..utils import (
    check_command_available,
    get_target_pid,
    run_command_async,
    run_command_sync,
)
from .base import BaseFaultInjector

logger = get_logger(__name__)


class NetworkFaultInjector(BaseFaultInjector):
    """Injects network faults using Linux tc and iptables."""

    def __init__(self) -> None:
        self._check_prerequisites()

    def _check_prerequisites(self) -> None:
        """Check if required tools are available."""
        for cmd in ["tc", "iptables"]:
            if not check_command_available(cmd):
                logger.warning(
                    f"Command '{cmd}' not found. Network faults may not work correctly."
                )

    def _get_interface(self, target: Target, parameters: Dict[str, Any]) -> str:
        """Determine the network interface to use."""
        if "interface" in parameters:
            return parameters["interface"]
        return "eth0"

    def _build_tc_qdisc_command(
        self,
        interface: str,
        action: str = "add",
    ) -> List[str]:
        """Build tc qdisc command for netem."""
        return ["tc", "qdisc", action, "dev", interface, "root", "netem"]

    def _build_latency_params(self, parameters: Dict[str, Any]) -> List[str]:
        """Build tc parameters for latency injection."""
        params = []
        latency = parameters.get("latency_ms", 100)
        jitter = parameters.get("jitter_ms", 0)
        correlation = parameters.get("correlation", 0)

        params.extend(["delay", f"{latency}ms"])
        if jitter > 0:
            params.extend([f"{jitter}ms"])
            if correlation > 0:
                params.extend([f"{correlation}%"])
        return params

    def _build_loss_params(self, parameters: Dict[str, Any]) -> List[str]:
        """Build tc parameters for packet loss injection."""
        params = []
        loss_rate = parameters.get("loss_rate", 5)
        correlation = parameters.get("correlation", 0)

        params.extend(["loss", f"{loss_rate}%"])
        if correlation > 0:
            params.extend([f"{correlation}%"])
        return params

    def _build_bandwidth_params(self, parameters: Dict[str, Any]) -> List[str]:
        """Build tc parameters for bandwidth limitation."""
        rate = parameters.get("rate_kbps", 1000)
        return ["rate", f"{rate}kbit"]

    async def inject(
        self,
        target: Target,
        parameters: Dict[str, Any],
    ) -> FaultInstance:
        """Inject network fault on the target."""
        instance = self._create_instance(target, parameters.get("fault_type", FaultType.NETWORK_LATENCY), parameters)
        instance.status = FaultStatus.INJECTING

        pid_ns = get_target_pid(target)
        interface = self._get_interface(target, parameters)
        fault_type = parameters.get("fault_type", FaultType.NETWORK_LATENCY)

        try:
            cleanup_cmds: List[str] = []

            await self._clear_existing_netem(interface, pid_ns)
            cleanup_cmds.append(f"tc qdisc del dev {interface} root netem 2>/dev/null || true")

            if fault_type == FaultType.NETWORK_LATENCY:
                cmd = self._build_tc_qdisc_command(interface) + self._build_latency_params(parameters)
            elif fault_type == FaultType.NETWORK_LOSS:
                cmd = self._build_tc_qdisc_command(interface) + self._build_loss_params(parameters)
            elif fault_type == FaultType.NETWORK_BANDWIDTH:
                cmd = self._build_tc_qdisc_command(interface) + self._build_bandwidth_params(parameters)
            else:
                raise ValueError(f"Unsupported network fault type: {fault_type}")

            if "destination_ip" in parameters:
                iptables_cmd = self._build_iptables_mangle_cmd(
                    parameters["destination_ip"],
                    parameters.get("destination_port"),
                )
                code, _, stderr = await run_command_async(iptables_cmd, pid_namespace=pid_ns)
                if code != 0:
                    logger.warning(f"iptables mangle failed: {stderr}")
                cleanup_cmds.append(
                    f"iptables -t mangle -D POSTROUTING -d {parameters['destination_ip']} "
                    f"-j MARK --set-mark 1 2>/dev/null || true"
                )

            code, stdout, stderr = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)

            if code != 0:
                instance.status = FaultStatus.FAILED
                instance.error = f"tc command failed: {stderr}"
                logger.error(f"Failed to inject network fault: {stderr}")
                return instance

            instance.status = FaultStatus.ACTIVE
            instance.injected_at = datetime.now()
            instance.cleanup_commands = cleanup_cmds
            instance.parameters["interface"] = interface
            logger.info(
                f"Successfully injected {fault_type} on {target.name} "
                f"(interface={interface}, params={parameters})"
            )
            return instance

        except Exception as e:
            instance.status = FaultStatus.FAILED
            instance.error = str(e)
            logger.exception(f"Exception during network fault injection: {e}")
            return instance

    async def rollback(self, instance: FaultInstance) -> bool:
        """Rollback network fault."""
        if instance.status == FaultStatus.ROLLED_BACK:
            logger.info(f"Fault already rolled back: {instance.instance_id}")
            return True

        instance.status = FaultStatus.ROLLING_BACK
        pid_ns = get_target_pid(instance.target)
        interface = instance.parameters.get("interface", "eth0")

        try:
            for cleanup_cmd in reversed(instance.cleanup_commands):
                code, _, stderr = await run_command_async(
                    cleanup_cmd.split(),
                    pid_namespace=pid_ns,
                    timeout=30,
                )
                if code != 0:
                    logger.warning(f"Cleanup command failed: {cleanup_cmd}: {stderr}")

            await self._clear_existing_netem(interface, pid_ns)

            instance.status = FaultStatus.ROLLED_BACK
            instance.rolled_back_at = datetime.now()
            logger.info(f"Successfully rolled back network fault: {instance.instance_id}")
            return True

        except Exception as e:
            instance.status = FaultStatus.FAILED
            instance.rollback_error = str(e)
            logger.exception(f"Exception during network fault rollback: {e}")
            return False

    def get_rollback_commands(self, instance: FaultInstance) -> List[str]:
        """Get commands to rollback this fault."""
        interface = instance.parameters.get("interface", "eth0")
        cmds = list(reversed(instance.cleanup_commands))
        cmds.append(f"tc qdisc del dev {interface} root netem 2>/dev/null || true")
        return cmds

    async def _clear_existing_netem(
        self,
        interface: str,
        pid_ns: Optional[int] = None,
    ) -> None:
        """Clear any existing netem qdisc on the interface."""
        cmd = ["tc", "qdisc", "del", "dev", interface, "root", "netem"]
        code, _, _ = await run_command_async(cmd, pid_namespace=pid_ns, timeout=10)
        if code == 0:
            logger.debug(f"Cleared existing netem qdisc on {interface}")

    def _build_iptables_mangle_cmd(
        self,
        destination_ip: str,
        destination_port: Optional[int] = None,
    ) -> List[str]:
        """Build iptables mangle command to mark specific traffic."""
        cmd = [
            "iptables", "-t", "mangle", "-A", "POSTROUTING",
            "-d", destination_ip,
            "-j", "MARK", "--set-mark", "1",
        ]
        if destination_port:
            cmd.extend(["--dport", str(destination_port)])
        return cmd

    def is_active(self, instance: FaultInstance) -> bool:
        """Check if the network fault is still active."""
        if instance.status != FaultStatus.ACTIVE:
            return False

        pid_ns = get_target_pid(instance.target)
        interface = instance.parameters.get("interface", "eth0")
        cmd = ["tc", "qdisc", "show", "dev", interface]

        code, stdout, _ = run_command_sync(cmd, pid_namespace=pid_ns, timeout=10)
        return code == 0 and "netem" in stdout
