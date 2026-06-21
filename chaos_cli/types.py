"""Core data types and models for chaos CLI."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4


class FaultType(str, Enum):
    """Types of faults that can be injected."""
    NETWORK_LATENCY = "network_latency"
    NETWORK_LOSS = "network_loss"
    NETWORK_BANDWIDTH = "network_bandwidth"
    CPU_STRESS = "cpu_stress"
    MEMORY_STRESS = "memory_stress"
    DISK_IO_STRESS = "disk_io_stress"
    HTTP_FAULT = "http_fault"


class TargetType(str, Enum):
    """Types of targets for fault injection."""
    K8S_POD = "k8s_pod"
    DOCKER_CONTAINER = "docker_container"
    HOST = "host"


class ExperimentStatus(str, Enum):
    """Status of an experiment."""
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    ROLLBACK_IN_PROGRESS = "rollback_in_progress"
    ROLLBACK_COMPLETED = "rollback_completed"
    ROLLBACK_FAILED = "rollback_failed"
    STEADY_STATE_VIOLATED = "steady_state_violated"


class FaultStatus(str, Enum):
    """Status of a fault injection."""
    PENDING = "pending"
    INJECTING = "injecting"
    ACTIVE = "active"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"
    ROLLBACK_FAILED = "rollback_failed"


@dataclass
class Target:
    """Represents a target for fault injection."""
    target_id: str
    target_type: TargetType
    name: str
    namespace: Optional[str] = None
    labels: Dict[str, str] = field(default_factory=dict)
    annotations: Dict[str, str] = field(default_factory=dict)
    host_ip: Optional[str] = None
    pod_ip: Optional[str] = None
    container_id: Optional[str] = None
    pid: Optional[int] = None
    extra: Dict[str, Any] = field(default_factory=dict)


@dataclass
class FaultConfig:
    """Configuration for a fault injection."""
    fault_id: UUID = field(default_factory=uuid4)
    fault_type: FaultType = FaultType.NETWORK_LATENCY
    parameters: Dict[str, Any] = field(default_factory=dict)
    duration: int = 300
    target_selectors: Dict[str, Any] = field(default_factory=dict)
    target_ratio: float = 1.0
    timeout: int = 300


@dataclass
class FaultInstance:
    """An instance of a fault injected on a specific target."""
    target: Target
    fault_type: FaultType
    instance_id: UUID = field(default_factory=uuid4)
    fault_id: UUID = field(default_factory=uuid4)
    parameters: Dict[str, Any] = field(default_factory=dict)
    status: FaultStatus = FaultStatus.PENDING
    injected_at: Optional[datetime] = None
    rolled_back_at: Optional[datetime] = None
    error: Optional[str] = None
    rollback_error: Optional[str] = None
    process_pid: Optional[int] = None
    cleanup_commands: List[str] = field(default_factory=list)


@dataclass
class SteadyStateAssertion:
    """A steady state assertion to validate."""
    name: str
    type: str
    spec: Dict[str, Any]
    threshold: Optional[Dict[str, Any]] = None


@dataclass
class AssertionResult:
    """Result of a steady state assertion."""
    name: str
    passed: bool
    actual_value: Any
    expected_value: Any
    error: Optional[str] = None
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class SteadyStateCheckResult:
    """Result of a steady state check."""
    phase: str
    assertions: List[AssertionResult] = field(default_factory=list)
    all_passed: bool = True
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class ExperimentConfig:
    """Configuration for a chaos experiment."""
    name: str
    description: str = ""
    faults: List[FaultConfig] = field(default_factory=list)
    steady_state_assertions: List[SteadyStateAssertion] = field(default_factory=list)
    execution_mode: str = "serial"
    max_parallel: int = 1
    default_timeout: int = 300
    auto_rollback: bool = True
    tags: List[str] = field(default_factory=list)


@dataclass
class ExperimentState:
    """Runtime state of an experiment."""
    experiment_id: UUID = field(default_factory=uuid4)
    config: Optional[ExperimentConfig] = None
    status: ExperimentStatus = ExperimentStatus.PENDING
    targets: List[Target] = field(default_factory=list)
    fault_instances: List[FaultInstance] = field(default_factory=list)
    pre_check_result: Optional[SteadyStateCheckResult] = None
    post_check_result: Optional[SteadyStateCheckResult] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    error: Optional[str] = None
    events: List[Dict[str, Any]] = field(default_factory=list)

    def add_event(self, event_type: str, message: str, **kwargs: Any) -> None:
        """Add an event to the experiment timeline."""
        self.events.append({
            "timestamp": datetime.now().isoformat(),
            "type": event_type,
            "message": message,
            **kwargs
        })
