"""HTTP fault injection using iptables redirection and a local HTTP proxy."""
from __future__ import annotations

import asyncio
import json
import socket
from datetime import datetime
from threading import Thread
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from ..logger import get_logger
from ..types import FaultInstance, FaultStatus, FaultType, Target
from ..utils import (
    get_target_pid,
    run_command_async,
    run_shell_command_async,
    start_background_process,
    stop_process,
)
from .base import BaseFaultInjector

logger = get_logger(__name__)


class HTTPFaultInjector(BaseFaultInjector):
    """Injects HTTP faults using iptables and a local HTTP proxy."""

    def __init__(self, proxy_port_range: tuple = (18080, 18180)) -> None:
        self.proxy_port_range = proxy_port_range
        self._used_ports: Dict[str, int] = {}

    def _get_available_port(self, key: str) -> int:
        """Get an available port for the proxy."""
        if key in self._used_ports:
            return self._used_ports[key]

        for port in range(self.proxy_port_range[0], self.proxy_port_range[1]):
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.bind(("127.0.0.1", port))
                sock.close()
                self._used_ports[key] = port
                return port
            except OSError:
                continue
        raise RuntimeError("No available ports for HTTP fault proxy")

    def _build_proxy_script(
        self,
        parameters: Dict[str, Any],
        proxy_port: int,
    ) -> str:
        """Build the Python proxy script that injects HTTP faults."""
        target_host = parameters.get("target_host", "localhost")
        target_port = parameters.get("target_port", 80)
        fault_type = parameters.get("http_fault_type", "status")
        route_pattern = parameters.get("route_pattern", "/")
        status_code = parameters.get("status_code", 500)
        response_body = parameters.get("response_body", json.dumps({"error": "chaos_injected"}))
        timeout_ms = parameters.get("timeout_ms", 30000)
        truncate_percent = parameters.get("truncate_percent", 50)
        fault_percent = parameters.get("fault_percent", 100)

        script = f'''
import asyncio
import json
import random
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError

TARGET_HOST = "{target_host}"
TARGET_PORT = {target_port}
FAULT_TYPE = "{fault_type}"
ROUTE_PATTERN = "{route_pattern}"
STATUS_CODE = {status_code}
RESPONSE_BODY = {json.dumps(response_body)}
TIMEOUT_MS = {timeout_ms}
TRUNCATE_PERCENT = {truncate_percent}
FAULT_PERCENT = {fault_percent}

class FaultInjectingHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def _should_inject_fault(self, path):
        if not path.startswith(ROUTE_PATTERN):
            return False
        return random.random() * 100 < FAULT_PERCENT

    def _do_fault(self, method):
        path = self.path

        if self._should_inject_fault(path):
            if FAULT_TYPE == "status":
                self.send_response(STATUS_CODE)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(RESPONSE_BODY)))
                self.send_header("X-Chaos-Injected", "true")
                self.end_headers()
                self.wfile.write(RESPONSE_BODY.encode())
                return

            elif FAULT_TYPE == "timeout":
                import time
                time.sleep(TIMEOUT_MS / 1000.0)
                self._forward_request(method)
                return

            elif FAULT_TYPE == "truncate":
                self._forward_request(method, truncate=True)
                return

        self._forward_request(method)

    def _forward_request(self, method, truncate=False):
        try:
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length) if content_length > 0 else b""

            url = f"http://{{TARGET_HOST}}:{{TARGET_PORT}}{{self.path}}"
            headers = {{k: v for k, v in self.headers.items()
                       if k.lower() not in ("host", "content-length")}}

            req = Request(url, data=body, headers=headers, method=method)
            resp = urlopen(req, timeout=TIMEOUT_MS / 1000.0)

            resp_body = resp.read()

            if truncate:
                truncate_len = max(1, int(len(resp_body) * TRUNCATE_PERCENT / 100))
                resp_body = resp_body[:truncate_len]

            self.send_response(resp.status)
            for k, v in resp.headers.items():
                if k.lower() != "content-length":
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(resp_body)))
            if truncate:
                self.send_header("X-Chaos-Truncated", "true")
            self.end_headers()
            self.wfile.write(resp_body)

        except HTTPError as e:
            self.send_response(e.code)
            self.send_header("Content-Type", "application/json")
            err_body = json.dumps({{"error": str(e)}}).encode()
            self.send_header("Content-Length", str(len(err_body)))
            self.end_headers()
            self.wfile.write(err_body)
        except Exception as e:
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            err_body = json.dumps({{"error": str(e)}}).encode()
            self.send_header("Content-Length", str(len(err_body)))
            self.end_headers()
            self.wfile.write(err_body)

    def do_GET(self):
        self._do_fault("GET")

    def do_POST(self):
        self._do_fault("POST")

    def do_PUT(self):
        self._do_fault("PUT")

    def do_DELETE(self):
        self._do_fault("DELETE")

    def do_PATCH(self):
        self._do_fault("PATCH")

    def do_HEAD(self):
        self._do_fault("HEAD")

    def do_OPTIONS(self):
        self._do_fault("OPTIONS")

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", {proxy_port}), FaultInjectingHandler)
    print(f"HTTP fault proxy running on port {proxy_port}", flush=True)
    server.serve_forever()
'''
        return script

    async def inject(
        self,
        target: Target,
        parameters: Dict[str, Any],
    ) -> FaultInstance:
        """Inject HTTP fault on the target."""
        instance = self._create_instance(target, FaultType.HTTP_FAULT, parameters)
        instance.status = FaultStatus.INJECTING

        pid_ns = get_target_pid(target)
        instance_key = f"{target.target_id}-{instance.instance_id}"

        try:
            proxy_port = self._get_available_port(instance_key)
            target_port = parameters.get("target_port", 80)
            instance.parameters["proxy_port"] = proxy_port

            script_path = f"/tmp/http_fault_proxy_{proxy_port}.py"
            script_content = self._build_proxy_script(parameters, proxy_port)

            write_cmd = ["sh", "-c", f"cat > {script_path} << 'SCRIPT_EOF'\n{script_content}\nSCRIPT_EOF"]
            code, _, stderr = await run_command_async(write_cmd, pid_namespace=pid_ns, timeout=30)
            if code != 0:
                instance.status = FaultStatus.FAILED
                instance.error = f"Failed to write proxy script: {stderr}"
                return instance

            proxy_cmd = ["python3", script_path]
            proc, log_file = start_background_process(proxy_cmd, pid_namespace=pid_ns)
            instance.process_pid = proc.pid
            instance.parameters["log_file"] = log_file
            instance.parameters["script_path"] = script_path

            await asyncio.sleep(2)

            if proc.poll() is not None:
                instance.status = FaultStatus.FAILED
                instance.error = "Proxy process died immediately"
                return instance

            iptables_cmd = [
                "iptables", "-t", "nat", "-A", "PREROUTING",
                "-p", "tcp", "--dport", str(target_port),
                "-j", "REDIRECT", "--to-port", str(proxy_port),
            ]
            code, _, stderr = await run_command_async(iptables_cmd, pid_namespace=pid_ns, timeout=30)
            if code != 0:
                logger.warning(f"iptables redirect failed: {stderr}")

            instance.cleanup_commands = [
                f"iptables -t nat -D PREROUTING -p tcp --dport {target_port} -j REDIRECT --to-port {proxy_port} 2>/dev/null || true",
                f"rm -f {script_path}",
                f"kill -TERM {proc.pid} 2>/dev/null || true",
                f"kill -KILL {proc.pid} 2>/dev/null || true",
            ]

            instance.status = FaultStatus.ACTIVE
            instance.injected_at = datetime.now()
            logger.info(
                f"Successfully injected HTTP fault on {target.name} "
                f"(proxy_port={proxy_port}, target_port={target_port}, params={parameters})"
            )
            return instance

        except Exception as e:
            instance.status = FaultStatus.FAILED
            instance.error = str(e)
            logger.exception(f"Exception during HTTP fault injection: {e}")
            return instance

    async def rollback(self, instance: FaultInstance) -> bool:
        """Rollback HTTP fault."""
        if instance.status == FaultStatus.ROLLED_BACK:
            logger.info(f"Fault already rolled back: {instance.instance_id}")
            return True

        instance.status = FaultStatus.ROLLING_BACK
        pid_ns = get_target_pid(instance.target)
        errors: List[str] = []

        try:
            for cleanup_cmd in reversed(instance.cleanup_commands):
                code, _, stderr = await run_shell_command_async(
                    cleanup_cmd,
                    pid_namespace=pid_ns,
                    timeout=10,
                )
                if code != 0:
                    logger.debug(f"Cleanup command: {cleanup_cmd}: {stderr}")

            if instance.process_pid:
                try:
                    stopped = stop_process(instance.process_pid)
                    if not stopped:
                        try:
                            import os as _os
                            _os.kill(instance.process_pid, 0)
                            errors.append(
                                f"proxy process {instance.process_pid} still running after kill"
                            )
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                except Exception as e:
                    errors.append(f"failed to stop proxy process: {e}")

            script_path = instance.parameters.get("script_path")
            if script_path:
                await run_command_async(
                    ["rm", "-f", script_path],
                    pid_namespace=pid_ns,
                    timeout=5,
                )

            target_port = instance.parameters.get("target_port", 80)
            proxy_port = instance.parameters.get("proxy_port", 8080)
            check_code, _, _ = await run_shell_command_async(
                f"iptables -t nat -C PREROUTING -p tcp --dport {target_port} -j REDIRECT --to-port {proxy_port}",
                pid_namespace=pid_ns,
                timeout=5,
            )
            if check_code == 0:
                errors.append(
                    f"iptables redirect rule still exists "
                    f"(dport={target_port} -> {proxy_port})"
                )

            if script_path:
                test_code, _, _ = await run_command_async(
                    ["test", "-f", script_path],
                    pid_namespace=pid_ns,
                    timeout=5,
                )
                if test_code == 0:
                    errors.append(f"temp script {script_path} still exists after deletion")

            instance_key = f"{instance.target.target_id}-{instance.instance_id}"
            if instance_key in self._used_ports:
                del self._used_ports[instance_key]

            if errors:
                instance.status = FaultStatus.ROLLBACK_FAILED
                instance.rollback_error = "; ".join(errors)
                logger.error(
                    f"HTTP fault rollback verification failed for {instance.instance_id}: "
                    + "; ".join(errors)
                )
                return False

            instance.status = FaultStatus.ROLLED_BACK
            instance.rolled_back_at = datetime.now()
            logger.info(f"Successfully rolled back HTTP fault: {instance.instance_id}")
            return True

        except Exception as e:
            instance.status = FaultStatus.ROLLBACK_FAILED
            instance.rollback_error = str(e)
            logger.exception(f"Exception during HTTP fault rollback: {e}")
            return False

    def get_rollback_commands(self, instance: FaultInstance) -> List[str]:
        """Get commands to rollback this fault."""
        cmds = list(reversed(instance.cleanup_commands))
        if instance.process_pid:
            cmds.append(f"kill -TERM {instance.process_pid} 2>/dev/null || true")
        script_path = instance.parameters.get("script_path")
        if script_path:
            cmds.append(f"rm -f {script_path}")
        return cmds
