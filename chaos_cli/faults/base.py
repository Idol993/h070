"""Base class for all fault injectors."""
from __future__ import annotations

import abc
from typing import Dict, List

from ..types import FaultInstance, FaultStatus, Target


class BaseFaultInjector(abc.ABC):
    """Abstract base class for fault injectors."""

    @abc.abstractmethod
    async def inject(self, target: Target, parameters: Dict) -> FaultInstance:
        """Inject fault on the target."""
        ...

    @abc.abstractmethod
    async def rollback(self, instance: FaultInstance) -> bool:
        """Rollback the fault on the target."""
        ...

    @abc.abstractmethod
    def get_rollback_commands(self, instance: FaultInstance) -> List[str]:
        """Get commands needed to rollback the fault."""
        ...

    def _create_instance(
        self,
        target: Target,
        fault_type,
        parameters: Dict,
    ) -> FaultInstance:
        """Create a new fault instance."""
        from ..types import FaultInstance
        from uuid import uuid4
        return FaultInstance(
            instance_id=uuid4(),
            target=target,
            fault_type=fault_type,
            parameters=parameters,
            status=FaultStatus.PENDING,
        )
