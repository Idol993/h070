"""Configuration loading and management."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict, Optional

import yaml

from .types import ExperimentConfig, FaultConfig, FaultType, SteadyStateAssertion


DEFAULT_CONFIG = {
    "database": {
        "path": "~/.chaos/experiments.db",
    },
    "heartbeat": {
        "path": "~/.chaos/heartbeat",
        "interval": 10,
    },
    "defaults": {
        "duration": 300,
        "timeout": 300,
        "auto_rollback": True,
        "execution_mode": "serial",
        "max_parallel": 1,
    },
    "k8s": {
        "kubeconfig": "~/.kube/config",
        "context": None,
    },
    "docker": {
        "base_url": "unix:///var/run/docker.sock",
    },
}


class ConfigLoader:
    """Loads and merges configuration from multiple sources.

    Priority: CLI args > experiment YAML > ~/.chaos/config.yaml > defaults
    """

    def __init__(self) -> None:
        self._user_config: Dict[str, Any] = {}
        self._load_user_config()

    def _load_user_config(self) -> None:
        """Load configuration from ~/.chaos/config.yaml."""
        config_path = Path.home() / ".chaos" / "config.yaml"
        if config_path.exists():
            try:
                with open(config_path, "r", encoding="utf-8") as f:
                    self._user_config = yaml.safe_load(f) or {}
            except Exception:
                self._user_config = {}

    def get(self, key: str, default: Any = None) -> Any:
        """Get a configuration value."""
        keys = key.split(".")
        value = self._user_config
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                break
        else:
            return value

        value = DEFAULT_CONFIG
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default
        return value

    def merge_with_cli(self, cli_config: Dict[str, Any]) -> Dict[str, Any]:
        """Merge user config with CLI arguments (CLI takes priority)."""
        merged = self._deep_merge(DEFAULT_CONFIG, self._user_config)
        merged = self._deep_merge(merged, cli_config)
        return merged

    @staticmethod
    def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
        """Deep merge two dictionaries."""
        result = dict(base)
        for key, value in override.items():
            if (
                key in result
                and isinstance(result[key], dict)
                and isinstance(value, dict)
            ):
                result[key] = ConfigLoader._deep_merge(result[key], value)
            else:
                result[key] = value
        return result


def load_experiment_file(file_path: str) -> ExperimentConfig:
    """Load experiment configuration from a YAML file."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Experiment file not found: {file_path}")

    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}

    return parse_experiment_config(data)


def parse_experiment_config(data: Dict[str, Any]) -> ExperimentConfig:
    """Parse experiment configuration from dictionary."""
    faults = []
    for fault_data in data.get("faults", []):
        raw_type = fault_data["type"]
        try:
            fault_type = FaultType(raw_type)
        except ValueError:
            raise ValueError(
                f"Unknown fault type '{raw_type}'. "
                f"Supported types: {[t.value for t in FaultType]}"
            )
        faults.append(FaultConfig(
            fault_type=fault_type,
            parameters=fault_data.get("parameters", {}),
            duration=fault_data.get("duration", 300),
            target_selectors=fault_data.get("target_selectors", {}),
            target_ratio=fault_data.get("target_ratio", 1.0),
            timeout=fault_data.get("timeout", 300),
        ))

    assertions = []
    for assertion_data in data.get("steady_state", []):
        assertions.append(SteadyStateAssertion(
            name=assertion_data["name"],
            type=assertion_data["type"],
            spec=assertion_data.get("spec", {}),
            threshold=assertion_data.get("threshold"),
        ))

    return ExperimentConfig(
        name=data.get("name", "unnamed-experiment"),
        description=data.get("description", ""),
        faults=faults,
        steady_state_assertions=assertions,
        execution_mode=data.get("execution_mode", "serial"),
        max_parallel=data.get("max_parallel", 1),
        default_timeout=data.get("default_timeout", 300),
        auto_rollback=data.get("auto_rollback", True),
        tags=data.get("tags", []),
    )


def expand_path(path: str) -> str:
    """Expand user home directory in path."""
    return os.path.expanduser(path)
