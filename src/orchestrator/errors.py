"""Typed errors used across the orchestrator."""


class OrchestratorError(Exception):
    """Base class for all orchestrator failures."""


class DurabilityError(OrchestratorError):
    """A planned action would leave a chunk below its redundancy policy."""


class ChunkLockedError(OrchestratorError):
    """The chunk already has an in-flight migration lease."""


class LeaseStaleError(OrchestratorError):
    """The caller holds a lease that has expired or been superseded."""


class WindowExceededError(OrchestratorError):
    """The maintenance window no longer permits new migration steps."""


class IoBudgetExceededError(OrchestratorError):
    """The migration traffic cap (business I/O guarantee) was exhausted."""


class ReplaceConflictError(OrchestratorError):
    """A replace operation is already registered for the target device."""


class JournalError(OrchestratorError):
    """Durable journal read/write failure."""


class BackendError(OrchestratorError):
    """Backend (simulator or real btrfs adapter) rejected an action."""


class CoordinatorLockedError(OrchestratorError):
    """Another coordinator process already owns the state directory."""


class InjectedCrash(OrchestratorError):
    """Raised by chaos hooks to simulate a hard process kill mid-step."""
