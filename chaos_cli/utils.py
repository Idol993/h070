"""Common utilities for chaos CLI."""
from __future__ import annotations

import asyncio
import json
import os
import random
import shutil
import signal
import subprocess
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import psutil

from .types import Target, TargetType


async def run_command_async(
    cmd: List[str],
    timeout: int = 30,
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    pid_namespace: Optional[int] = None,
) -> Tuple[int, str, str]:
    """Run a shell command asynchronously."""
    if pid_namespace is not None:
        cmd = ["nsenter", "--target", str(pid_namespace), "--net", "--pid"] + cmd

    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
            env=merged_env,
        )
    except FileNotFoundError:
        return -1, "", f"Command not found: {cmd[0]}"

    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
        return proc.returncode or 0, stdout_bytes.decode("utf-8", errors="replace"), stderr_bytes.decode("utf-8", errors="replace")
    except asyncio.TimeoutError:
        proc.kill()
        try:
            await proc.wait()
        except Exception:
            pass
        return -1, "", f"Command timed out after {timeout}s"


_IS_WINDOWS = os.name == "nt"


async def run_shell_command_async(
    shell_cmd: str,
    timeout: int = 30,
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    pid_namespace: Optional[int] = None,
) -> Tuple[int, str, str]:
    """Run a shell command string (with pipes, redirects, || etc.).

    On Linux / inside containers the command runs via ``sh -c``; on
    Windows it falls back to ``cmd /c`` so that native shell operators
    (``2>nul``, ``||``, ``|``) still work.
    """
    if pid_namespace is not None:
        cmd = ["nsenter", "--target", str(pid_namespace), "--net", "--pid",
               "sh", "-c", shell_cmd]
    elif _IS_WINDOWS:
        cmd = ["cmd", "/c", shell_cmd]
    else:
        cmd = ["sh", "-c", shell_cmd]

    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
            env=merged_env,
        )
    except FileNotFoundError:
        return -1, "", f"Shell interpreter not found for command: {shell_cmd}"

    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
        return proc.returncode or 0, stdout_bytes.decode("utf-8", errors="replace"), stderr_bytes.decode("utf-8", errors="replace")
    except asyncio.TimeoutError:
        proc.kill()
        try:
            await proc.wait()
        except Exception:
            pass
        return -1, "", f"Command timed out after {timeout}s"


def run_command_sync(
    cmd: List[str],
    timeout: int = 30,
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    pid_namespace: Optional[int] = None,
) -> Tuple[int, str, str]:
    """Run a shell command synchronously."""
    if pid_namespace is not None:
        cmd = ["nsenter", "--target", str(pid_namespace), "--net", "--pid"] + cmd

    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=cwd,
            env=merged_env,
        )
        return result.returncode, result.stdout, result.stderr
    except subprocess.TimeoutExpired:
        return -1, "", f"Command timed out after {timeout}s"
    except FileNotFoundError as e:
        return -1, "", f"Command not found: {e}"


def start_background_process(
    cmd: List[str],
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    pid_namespace: Optional[int] = None,
) -> Tuple[subprocess.Popen, str]:
    """Start a background process and return the Popen object."""
    if pid_namespace is not None:
        cmd = ["nsenter", "--target", str(pid_namespace), "--net", "--pid"] + cmd

    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)

    log_dir = Path.home() / ".chaos" / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"proc_{os.getpid()}_{abs(hash(tuple(cmd)))}.log"

    f = open(log_file, "a", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        stdout=f,
        stderr=f,
        cwd=cwd,
        env=merged_env,
        start_new_session=True,
    )
    return proc, str(log_file)


def stop_process(pid: int, signal_type: signal.Signals = signal.SIGTERM) -> bool:
    """Stop a process by PID."""
    try:
        if psutil.pid_exists(pid):
            os.kill(pid, signal_type)
            return True
        return False
    except ProcessLookupError:
        return False
    except PermissionError:
        return False


def check_command_available(command: str) -> bool:
    """Check if a command is available in PATH."""
    return shutil.which(command) is not None


def match_labels(target_labels: Dict[str, str], selector: Dict[str, Any]) -> bool:
    """Check if target labels match the selector.

    Supported selector formats:
    - {key: value} - exact match
    - {key: {"in": [v1, v2]}} - value in list
    - {key: {"notIn": [v1, v2]}} - value not in list
    - {key: {"exists": true}} - key exists
    """
    for key, condition in selector.items():
        if isinstance(condition, dict):
            if "in" in condition:
                if target_labels.get(key) not in condition["in"]:
                    return False
            elif "notIn" in condition:
                if target_labels.get(key) in condition["notIn"]:
                    return False
            elif "exists" in condition:
                if condition["exists"] and key not in target_labels:
                    return False
                if not condition["exists"] and key in target_labels:
                    return False
        else:
            if target_labels.get(key) != condition:
                return False
    return True


def select_targets_by_ratio(targets: List[Target], ratio: float) -> List[Target]:
    """Select a random subset of targets by ratio."""
    if ratio >= 1.0:
        return targets
    if ratio <= 0:
        return []
    count = max(1, int(len(targets) * ratio))
    return random.sample(targets, count)


def filter_targets(
    targets: List[Target],
    selectors: Dict[str, Any],
    ratio: float = 1.0,
) -> List[Target]:
    """Filter targets by selectors and ratio."""
    filtered = []
    for target in targets:
        if match_labels(target.labels, selectors):
            filtered.append(target)
    return select_targets_by_ratio(filtered, ratio)


def write_heartbeat(heartbeat_path: str, data: Dict[str, Any]) -> None:
    """Write heartbeat data to file."""
    path = Path(heartbeat_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def read_heartbeat(heartbeat_path: str) -> Optional[Dict[str, Any]]:
    """Read heartbeat data from file."""
    path = Path(heartbeat_path)
    if not path.exists():
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, IOError):
        return None


def get_target_pid(target: Target) -> Optional[int]:
    """Get PID for namespace operations from a target."""
    if target.target_type == TargetType.DOCKER_CONTAINER and target.pid:
        return target.pid
    if target.target_type == TargetType.K8S_POD and target.pid:
        return target.pid
    return None


def retry(
    func: Callable[..., Any],
    max_attempts: int = 3,
    delay: float = 1.0,
    *args: Any,
    **kwargs: Any,
) -> Any:
    """Simple retry wrapper."""
    last_exception = None
    for attempt in range(max_attempts):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            last_exception = e
            if attempt < max_attempts - 1:
                import time
                time.sleep(delay)
    raise last_exception if last_exception else RuntimeError("Retry failed")
