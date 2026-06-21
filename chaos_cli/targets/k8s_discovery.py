"""Kubernetes target discovery using kubernetes client-python."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from ..logger import get_logger
from ..types import Target, TargetType
from ..utils import match_labels

logger = get_logger(__name__)

try:
    from kubernetes import client, config
    KUBERNETES_AVAILABLE = True
except ImportError:
    KUBERNETES_AVAILABLE = False
    logger.warning("kubernetes package not available. K8s discovery will be disabled.")


class K8sTargetDiscovery:
    """Discovers Kubernetes resources (pods, nodes) as chaos targets."""

    def __init__(
        self,
        kubeconfig: Optional[str] = None,
        context: Optional[str] = None,
    ) -> None:
        self.kubeconfig = kubeconfig or os.path.expanduser("~/.kube/config")
        self.context = context
        self._core_v1 = None
        self._apps_v1 = None
        self._initialized = False

    def _initialize(self) -> None:
        """Initialize Kubernetes client."""
        if self._initialized:
            return

        if not KUBERNETES_AVAILABLE:
            raise RuntimeError("kubernetes package is not installed")

        try:
            if Path(self.kubeconfig).exists():
                config.load_kube_config(config_file=self.kubeconfig, context=self.context)
            else:
                config.load_incluster_config()

            self._core_v1 = client.CoreV1Api()
            self._apps_v1 = client.AppsV1Api()
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to initialize K8s client: {e}")
            raise

    def discover_pods(
        self,
        namespace: Optional[str] = None,
        label_selector: Optional[Dict[str, Any]] = None,
        field_selector: Optional[str] = None,
    ) -> List[Target]:
        """Discover K8s pods as targets.

        When *namespace* is provided, only pods in that namespace are
        returned (uses ``list_namespaced_pod``).  Otherwise all namespaces
        are scanned via ``list_pod_for_all_namespaces``.
        """
        self._initialize()

        targets: List[Target] = []
        label_selector_str = self._build_label_selector(label_selector) if label_selector else None

        try:
            if namespace:
                pods = self._core_v1.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=label_selector_str,
                    field_selector=field_selector,
                    watch=False,
                )
            else:
                pods = self._core_v1.list_pod_for_all_namespaces(
                    label_selector=label_selector_str,
                    field_selector=field_selector,
                    watch=False,
                )

            for pod in pods.items:
                if pod.status.phase != "Running":
                    continue

                labels = dict(pod.metadata.labels or {})

                if label_selector and not match_labels(labels, label_selector):
                    continue

                annotations = dict(pod.metadata.annotations or {})

                container_id = None
                if pod.status.container_statuses:
                    container_status = pod.status.container_statuses[0]
                    if container_status.container_id:
                        container_id = container_status.container_id.replace("docker://", "")

                target = Target(
                    target_id=f"k8s-pod-{pod.metadata.uid}",
                    target_type=TargetType.K8S_POD,
                    name=pod.metadata.name,
                    namespace=pod.metadata.namespace,
                    labels=labels,
                    annotations=annotations,
                    host_ip=pod.status.host_ip,
                    pod_ip=pod.status.pod_ip,
                    container_id=container_id,
                    extra={
                        "uid": pod.metadata.uid,
                        "node_name": pod.spec.node_name,
                        "service_account": pod.spec.service_account_name,
                    },
                )
                targets.append(target)

            logger.info(f"Discovered {len(targets)} K8s pods"
                        f"{' in namespace ' + namespace if namespace else ''}")
            return targets

        except Exception as e:
            logger.exception(f"Failed to discover K8s pods: {e}")
            raise

    def discover_deployment_pods(
        self,
        deployment_name: str,
        namespace: str = "default",
    ) -> List[Target]:
        """Discover pods belonging to a specific deployment."""
        self._initialize()

        try:
            deployment = self._apps_v1.read_namespaced_deployment(
                name=deployment_name,
                namespace=namespace,
            )
            selector = deployment.spec.selector.match_labels
            return self.discover_pods(namespace=namespace, label_selector=dict(selector))
        except Exception as e:
            logger.exception(f"Failed to discover deployment pods: {e}")
            raise

    def get_pod_pid(self, pod_name: str, namespace: str, container_name: Optional[str] = None) -> Optional[int]:
        """Get the PID of a pod's container using kubectl (requires local kubectl)."""
        import subprocess

        try:
            cmd = [
                "kubectl", "get", "pod", pod_name,
                "-n", namespace,
                "-o", "jsonpath='{.status.containerStatuses[0].containerID}'",
            ]
            if container_name:
                cmd[-1] = f"jsonpath='{{.status.containerStatuses[?(@.name==\"{container_name}\")].containerID}}'"

            result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            if result.returncode != 0:
                return None

            container_id = result.stdout.strip().strip("'")
            if not container_id or "docker://" not in container_id:
                return None

            container_id = container_id.replace("docker://", "")

            docker_cmd = ["docker", "inspect", "-f", "{{.State.Pid}}", container_id]
            docker_result = subprocess.run(docker_cmd, capture_output=True, text=True, timeout=10)
            if docker_result.returncode == 0:
                pid_str = docker_result.stdout.strip()
                if pid_str.isdigit():
                    return int(pid_str)
        except Exception as e:
            logger.debug(f"Failed to get pod PID: {e}")

        return None

    def enrich_with_pids(self, targets: List[Target]) -> List[Target]:
        """Enrich targets with container PIDs for namespace operations."""
        for target in targets:
            if target.target_type == TargetType.K8S_POD and not target.pid:
                if target.container_id:
                    try:
                        import subprocess
                        docker_cmd = ["docker", "inspect", "-f", "{{.State.Pid}}", target.container_id]
                        result = subprocess.run(docker_cmd, capture_output=True, text=True, timeout=10)
                        if result.returncode == 0:
                            pid_str = result.stdout.strip()
                            if pid_str.isdigit():
                                target.pid = int(pid_str)
                    except Exception as e:
                        logger.debug(f"Failed to get PID for container {target.container_id}: {e}")
        return targets

    @staticmethod
    def _build_label_selector(selectors: Dict[str, Any]) -> str:
        """Build K8s label selector string from dict."""
        parts = []
        for key, value in selectors.items():
            if isinstance(value, dict):
                if "in" in value:
                    values = ",".join(value["in"])
                    parts.append(f"{key} in ({values})")
                elif "notIn" in value:
                    values = ",".join(value["notIn"])
                    parts.append(f"{key} notin ({values})")
                elif "exists" in value:
                    if value["exists"]:
                        parts.append(key)
                    else:
                        parts.append(f"!{key}")
            else:
                parts.append(f"{key}={value}")
        return ",".join(parts)

    def list_namespaces(self) -> List[str]:
        """List all namespaces in the cluster."""
        self._initialize()
        try:
            namespaces = self._core_v1.list_namespace()
            return [ns.metadata.name for ns in namespaces.items]
        except Exception as e:
            logger.exception(f"Failed to list namespaces: {e}")
            raise

    def is_available(self) -> bool:
        """Check if K8s client is available and accessible."""
        if not KUBERNETES_AVAILABLE:
            return False
        try:
            self._initialize()
            self._core_v1.list_namespace()
            return True
        except Exception:
            return False
