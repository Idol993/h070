"""Docker container target discovery using Docker SDK."""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from ..logger import get_logger
from ..types import Target, TargetType
from ..utils import match_labels

logger = get_logger(__name__)

try:
    import docker
    DOCKER_AVAILABLE = True
except ImportError:
    DOCKER_AVAILABLE = False
    logger.warning("docker package not available. Docker discovery will be disabled.")


class DockerTargetDiscovery:
    """Discovers Docker containers as chaos targets."""

    def __init__(self, base_url: str = "unix:///var/run/docker.sock") -> None:
        self.base_url = base_url
        self._client: Optional["docker.DockerClient"] = None
        self._initialized = False

    def _initialize(self) -> None:
        """Initialize Docker client."""
        if self._initialized:
            return

        if not DOCKER_AVAILABLE:
            raise RuntimeError("docker package is not installed")

        try:
            self._client = docker.DockerClient(base_url=self.base_url)
            self._client.ping()
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to initialize Docker client: {e}")
            raise

    def discover_containers(
        self,
        label_selector: Optional[Dict[str, Any]] = None,
        status: str = "running",
    ) -> List[Target]:
        """Discover Docker containers as targets."""
        self._initialize()

        targets: List[Target] = []
        filters: Dict[str, Any] = {"status": status}

        if label_selector:
            label_filters = []
            for key, value in label_selector.items():
                if isinstance(value, (str, int, float, bool)):
                    label_filters.append(f"{key}={value}")
            if label_filters:
                filters["label"] = label_filters

        try:
            containers = self._client.containers.list(filters=filters)

            for container in containers:
                labels = dict(container.labels or {})

                if label_selector and not match_labels(labels, label_selector):
                    continue

                container_info = container.attrs
                pid = container_info.get("State", {}).get("Pid")
                network_settings = container_info.get("NetworkSettings", {})
                ip_address = network_settings.get("IPAddress")
                host_config = container_info.get("HostConfig", {})

                networks = network_settings.get("Networks", {})
                network_ips = {name: net.get("IPAddress") for name, net in networks.items()}

                target = Target(
                    target_id=f"docker-{container.id}",
                    target_type=TargetType.DOCKER_CONTAINER,
                    name=container.name,
                    labels=labels,
                    host_ip=ip_address,
                    pod_ip=ip_address,
                    container_id=container.id,
                    pid=pid,
                    extra={
                        "image": container_info.get("Config", {}).get("Image"),
                        "image_id": container_info.get("Image"),
                        "command": container_info.get("Config", {}).get("Cmd"),
                        "created": container_info.get("Created"),
                        "networks": network_ips,
                        "ports": network_settings.get("Ports", {}),
                        "cgroup_parent": host_config.get("CgroupParent"),
                    },
                )
                targets.append(target)

            logger.info(f"Discovered {len(targets)} Docker containers")
            return targets

        except Exception as e:
            logger.exception(f"Failed to discover Docker containers: {e}")
            raise

    def get_container_pid(self, container_id: str) -> Optional[int]:
        """Get the PID of a running container."""
        self._initialize()
        try:
            container = self._client.containers.get(container_id)
            return container.attrs.get("State", {}).get("Pid")
        except Exception as e:
            logger.debug(f"Failed to get container PID: {e}")
            return None

    def exec_in_container(
        self,
        container_id: str,
        cmd: List[str],
        timeout: int = 30,
    ) -> tuple[int, str, str]:
        """Execute a command inside a container."""
        self._initialize()
        try:
            container = self._client.containers.get(container_id)
            exit_code, output = container.exec_run(cmd, timeout=timeout)
            if isinstance(output, bytes):
                output_str = output.decode("utf-8", errors="replace")
            else:
                output_str = str(output)
            return exit_code, output_str, ""
        except Exception as e:
            logger.debug(f"Failed to exec in container: {e}")
            return -1, "", str(e)

    def enter_namespace(
        self,
        container_id: str,
        cmd: List[str],
        namespaces: List[str] = None,
    ) -> List[str]:
        """Build nsenter command to run in container's namespaces."""
        if namespaces is None:
            namespaces = ["--net", "--pid", "--ipc", "--uts", "--mnt"]

        pid = self.get_container_pid(container_id)
        if not pid:
            raise RuntimeError(f"Cannot get PID for container {container_id}")

        nsenter_cmd = ["nsenter", "--target", str(pid)]
        nsenter_cmd.extend(namespaces)
        nsenter_cmd.extend(cmd)
        return nsenter_cmd

    def enrich_with_pids(self, targets: List[Target]) -> List[Target]:
        """Ensure all targets have PIDs populated."""
        for target in targets:
            if target.target_type == TargetType.DOCKER_CONTAINER and not target.pid:
                if target.container_id:
                    target.pid = self.get_container_pid(target.container_id)
        return targets

    def list_networks(self) -> List[Dict[str, Any]]:
        """List all Docker networks."""
        self._initialize()
        try:
            networks = self._client.networks.list()
            return [
                {
                    "id": net.id,
                    "name": net.name,
                    "driver": net.attrs.get("Driver"),
                    "scope": net.attrs.get("Scope"),
                }
                for net in networks
            ]
        except Exception as e:
            logger.exception(f"Failed to list networks: {e}")
            raise

    def is_available(self) -> bool:
        """Check if Docker client is available and accessible."""
        if not DOCKER_AVAILABLE:
            return False
        try:
            self._initialize()
            return True
        except Exception:
            return False
