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
    run_shell_command_async,
)
from .base import BaseFaultInjector

logger = get_logger(__name__)

_TC_HANDLE_BASE = 10


class NetworkFaultInjector(BaseFaultInjector):
    """Injects network faults using Linux tc and iptables.

    When *destination_ip* is specified the fault is applied **only** to
    traffic heading to that destination (optionally limited to a single
    *destination_port*).  All other traffic on the interface is left
    untouched.  This is achieved by:

    1. Replacing the root qdisc with ``htb``.
    2. Creating a default class (id 1 – unlimited, no netem).
    3. Creating a target class (id 10 – with netem attached).
    4. Installing a ``tc filter`` that matches the destination and
       directs matching packets into class 10.

    When *destination_ip* is **not** specified the original behaviour
    (netem on root) is used, affecting all traffic.
    """

    def __init__(self) -> None:
        self._check_prerequisites()

    def _check_prerequisites(self) -> None:
        for cmd in ["tc", "iptables"]:
            if not check_command_available(cmd):
                logger.warning(
                    f"Command '{cmd}' not found. Network faults may not work correctly."
                )

    def _get_interface(self, target: Target, parameters: Dict[str, Any]) -> str:
        return parameters.get("interface", "eth0")

    # ------------------------------------------------------------------
    # Parameter builders
    # ------------------------------------------------------------------

    def _build_netem_params(self, fault_type: FaultType, parameters: Dict[str, Any]) -> List[str]:
        if fault_type == FaultType.NETWORK_LATENCY:
            latency = parameters.get("latency_ms", 100)
            jitter = parameters.get("jitter_ms", 0)
            correlation = parameters.get("correlation", 0)
            params = ["delay", f"{latency}ms"]
            if jitter > 0:
                params.append(f"{jitter}ms")
                if correlation > 0:
                    params.append(f"{correlation}%")
            return params

        if fault_type == FaultType.NETWORK_LOSS:
            loss_rate = parameters.get("loss_rate", 5)
            correlation = parameters.get("correlation", 0)
            params = ["loss", f"{loss_rate}%"]
            if correlation > 0:
                params.append(f"{correlation}%")
            return params

        if fault_type == FaultType.NETWORK_BANDWIDTH:
            rate = parameters.get("rate_kbps", 1000)
            return ["rate", f"{rate}kbit"]

        raise ValueError(f"Unsupported network fault type: {fault_type}")

    # ------------------------------------------------------------------
    # Directed injection (destination_ip / destination_port)
    # ------------------------------------------------------------------

    async def _inject_directed(
        self,
        interface: str,
        fault_type: FaultType,
        parameters: Dict[str, Any],
        pid_ns: Optional[int],
        cleanup_cmds: List[str],
    ) -> tuple[int, str, str]:
        """Inject fault only for traffic matching destination_ip/port."""
        dest_ip = parameters["destination_ip"]
        dest_port = parameters.get("destination_port")
        netem_params = self._build_netem_params(fault_type, parameters)

        # 1. Replace root qdisc with htb
        cmd = ["tc", "qdisc", "add", "dev", interface, "root", "handle", "1:", "htb", "default", "1"]
        code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
        if code != 0:
            cmd = ["tc", "qdisc", "replace", "dev", interface, "root", "handle", "1:", "htb", "default", "1"]
            code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
            if code != 0:
                return code, out, err
        cleanup_cmds.append(f"tc qdisc del dev {interface} root 2>/dev/null || true")

        # 2. Default class (1:1) – unlimited, no impairment
        cmd = ["tc", "class", "add", "dev", interface, "parent", "1:", "classid", "1:1", "htb", "rate", "10gbit"]
        code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
        if code != 0:
            cmd = ["tc", "class", "replace", "dev", interface, "parent", "1:", "classid", "1:1", "htb", "rate", "10gbit"]
            code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
            if code != 0:
                return code, out, err
        cleanup_cmds.append(f"tc class del dev {interface} parent 1: classid 1:1 2>/dev/null || true")

        # 3. Target class (1:10) – netem attached
        cmd = ["tc", "class", "add", "dev", interface, "parent", "1:", "classid", "1:10", "htb", "rate", "10gbit"]
        code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
        if code != 0:
            cmd = ["tc", "class", "replace", "dev", interface, "parent", "1:", "classid", "1:10", "htb", "rate", "10gbit"]
            code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
            if code != 0:
                return code, out, err
        cleanup_cmds.append(f"tc class del dev {interface} parent 1: classid 1:10 2>/dev/null || true")

        # 4. Attach netem to target class
        cmd = ["tc", "qdisc", "add", "dev", interface, "parent", "1:10", "handle", "10:", "netem"] + netem_params
        code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
        if code != 0:
            return code, out, err
        cleanup_cmds.append(f"tc qdisc del dev {interface} parent 1:10 2>/dev/null || true")

        # 5. Filter: match destination and steer to 1:10
        filter_cmd = [
            "tc", "filter", "add", "dev", interface,
            "protocol", "ip", "parent", "1:", "prio", "1",
            "u32",
            "match", "ip", "dst", dest_ip,
        ]
        if dest_port:
            filter_cmd.extend(["match", "ip", "dport", str(dest_port), "0xffff"])
        filter_cmd.extend(["flowid", "1:10"])

        code, out, err = await run_command_async(filter_cmd, pid_namespace=pid_ns, timeout=30)
        if code != 0:
            logger.warning(f"tc filter failed: {err}")
        cleanup_cmds.append(
            f"tc filter del dev {interface} parent 1: prio 1 2>/dev/null || true"
        )

        return 0, "", ""

    # ------------------------------------------------------------------
    # Full-interface injection (original behaviour)
    # ------------------------------------------------------------------

    async def _inject_full_interface(
        self,
        interface: str,
        fault_type: FaultType,
        parameters: Dict[str, Any],
        pid_ns: Optional[int],
        cleanup_cmds: List[str],
    ) -> tuple[int, str, str]:
        """Inject fault on all traffic of the interface."""
        netem_params = self._build_netem_params(fault_type, parameters)
        await self._clear_existing_netem(interface, pid_ns)
        cleanup_cmds.append(f"tc qdisc del dev {interface} root netem 2>/dev/null || true")

        cmd = ["tc", "qdisc", "add", "dev", interface, "root", "netem"] + netem_params
        code, out, err = await run_command_async(cmd, pid_namespace=pid_ns, timeout=30)
        return code, out, err

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    async def inject(
        self,
        target: Target,
        parameters: Dict[str, Any],
    ) -> FaultInstance:
        """Inject network fault on the target."""
        fault_type = parameters.get("fault_type", FaultType.NETWORK_LATENCY)
        if isinstance(fault_type, str):
            fault_type = FaultType(fault_type)
        instance = self._create_instance(target, fault_type, parameters)
        instance.status = FaultStatus.INJECTING

        pid_ns = get_target_pid(target)
        interface = self._get_interface(target, parameters)

        try:
            cleanup_cmds: List[str] = []

            if "destination_ip" in parameters:
                code, stdout, stderr = await self._inject_directed(
                    interface, fault_type, parameters, pid_ns, cleanup_cmds,
                )
            else:
                code, stdout, stderr = await self._inject_full_interface(
                    interface, fault_type, parameters, pid_ns, cleanup_cmds,
                )

            if code != 0:
                instance.status = FaultStatus.FAILED
                instance.error = f"tc command failed: {stderr}"
                logger.error(f"Failed to inject network fault: {stderr}")
                return instance

            instance.status = FaultStatus.ACTIVE
            instance.injected_at = datetime.now()
            instance.cleanup_commands = cleanup_cmds
            instance.parameters["interface"] = interface
            instance.parameters["directed"] = "destination_ip" in parameters
            logger.info(
                f"Successfully injected {fault_type} on {target.name} "
                f"(interface={interface}, directed={'destination_ip' in parameters})"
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
                code, _, stderr = await run_shell_command_async(
                    cleanup_cmd,
                    pid_namespace=pid_ns,
                    timeout=30,
                )
                if code != 0:
                    logger.warning(f"Cleanup command failed: {cleanup_cmd}: {stderr}")

            if instance.parameters.get("directed"):
                await self._clear_htb(interface, pid_ns)
            else:
                await self._clear_existing_netem(interface, pid_ns)

            verify_code, verify_out, _ = await run_command_async(
                ["tc", "qdisc", "show", "dev", interface],
                pid_namespace=pid_ns,
                timeout=10,
            )
            if verify_code == 0 and "netem" in verify_out:
                instance.status = FaultStatus.ROLLBACK_FAILED
                instance.rollback_error = (
                    f"netem qdisc still present on {interface} after rollback"
                )
                logger.error(
                    f"Network fault rollback verification failed for "
                    f"{instance.instance_id}: netem still on {interface}"
                )
                return False

            instance.status = FaultStatus.ROLLED_BACK
            instance.rolled_back_at = datetime.now()
            logger.info(f"Successfully rolled back network fault: {instance.instance_id}")
            return True

        except Exception as e:
            instance.status = FaultStatus.ROLLBACK_FAILED
            instance.rollback_error = str(e)
            logger.exception(f"Exception during network fault rollback: {e}")
            return False

    def get_rollback_commands(self, instance: FaultInstance) -> List[str]:
        interface = instance.parameters.get("interface", "eth0")
        cmds = list(reversed(instance.cleanup_commands))
        if instance.parameters.get("directed"):
            cmds.append(f"tc qdisc del dev {interface} root 2>/dev/null || true")
        else:
            cmds.append(f"tc qdisc del dev {interface} root netem 2>/dev/null || true")
        return cmds

    async def _clear_existing_netem(
        self,
        interface: str,
        pid_ns: Optional[int] = None,
    ) -> None:
        cmd = ["tc", "qdisc", "del", "dev", interface, "root", "netem"]
        code, _, _ = await run_command_async(cmd, pid_namespace=pid_ns, timeout=10)
        if code == 0:
            logger.debug(f"Cleared existing netem qdisc on {interface}")

    async def _clear_htb(
        self,
        interface: str,
        pid_ns: Optional[int] = None,
    ) -> None:
        cmd = ["tc", "qdisc", "del", "dev", interface, "root"]
        code, _, _ = await run_command_async(cmd, pid_namespace=pid_ns, timeout=10)
        if code == 0:
            logger.debug(f"Cleared htb root qdisc on {interface}")

    def is_active(self, instance: FaultInstance) -> bool:
        if instance.status != FaultStatus.ACTIVE:
            return False

        pid_ns = get_target_pid(instance.target)
        interface = instance.parameters.get("interface", "eth0")
        cmd = ["tc", "qdisc", "show", "dev", interface]

        code, stdout, _ = run_command_sync(cmd, pid_namespace=pid_ns, timeout=10)
        return code == 0 and "netem" in stdout
