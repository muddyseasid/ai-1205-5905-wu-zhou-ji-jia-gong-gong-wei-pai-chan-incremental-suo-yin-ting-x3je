"""M8: Persistent machine availability — cross-generation locks, acceptance resume, and staged schedules."""

from cnc_spindle_index.machine_availability.availability_store import MachineAvailabilityLedger
from cnc_spindle_index.machine_availability.contracts import (
    AcceptanceResult,
    AvailabilityError,
    MachineAcceptanceRequest,
    MachineAcceptanceRecord,
    MachineHoldKind,
    MachineLockRecord,
    MachineLockResult,
    MachineResumeResult,
    ScheduleDestination,
    StagedScheduleDisposition,
    StagedScheduleRecord,
    StagedResolution,
    StagingStatus,
)
from cnc_spindle_index.machine_availability.service import MachineAvailabilityService

__all__ = [
    "AcceptanceResult",
    "AvailabilityError",
    "MachineAcceptanceRecord",
    "MachineAcceptanceRequest",
    "MachineAvailabilityLedger",
    "MachineAvailabilityService",
    "MachineHoldKind",
    "MachineLockRecord",
    "MachineLockResult",
    "MachineResumeResult",
    "ScheduleDestination",
    "StagedScheduleDisposition",
    "StagedScheduleRecord",
    "StagedResolution",
    "StagingStatus",
]
