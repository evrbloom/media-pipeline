from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional


class VideoStatus(str, Enum):
    FETCHED = "fetched"
    TRANSLATED = "translated"
    DOWNLOADED = "downloaded"
    UPLOADING = "uploading"
    UPLOADED = "uploaded"
    UPLOAD_UNCERTAIN = "upload_uncertain"
    FAILED = "failed"


class TaskOutcome(str, Enum):
    SUCCESS = "success"
    RETRYABLE_FAILURE = "retryable_failure"
    NON_RETRYABLE_FAILURE = "non_retryable_failure"
    UNCERTAIN_FAILURE = "uncertain_failure"
    SKIPPED_IDEMPOTENT = "skipped_idempotent"


@dataclass(frozen=True)
class TaskResult:
    outcome: TaskOutcome
    error_type: Optional[str] = None
    error_message: Optional[str] = None
    next_queue: Optional[str] = None
    next_message: Optional[Dict[str, Any]] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def ok(
        cls,
        *,
        next_queue: Optional[str] = None,
        next_message: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "TaskResult":
        return cls(
            outcome=TaskOutcome.SUCCESS,
            next_queue=next_queue,
            next_message=next_message,
            metadata=dict(metadata) if metadata is not None else {},
        )

    @classmethod
    def retryable(
        cls,
        error_type: str,
        error_message: str,
        *,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "TaskResult":
        return cls(
            outcome=TaskOutcome.RETRYABLE_FAILURE,
            error_type=error_type,
            error_message=error_message,
            metadata=dict(metadata) if metadata is not None else {},
        )

    @classmethod
    def non_retryable(
        cls,
        error_type: str,
        error_message: str,
        *,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "TaskResult":
        return cls(
            outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
            error_type=error_type,
            error_message=error_message,
            metadata=dict(metadata) if metadata is not None else {},
        )

    @classmethod
    def uncertain(
        cls,
        error_type: str,
        error_message: str,
        *,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "TaskResult":
        return cls(
            outcome=TaskOutcome.UNCERTAIN_FAILURE,
            error_type=error_type,
            error_message=error_message,
            metadata=dict(metadata) if metadata is not None else {},
        )

    @classmethod
    def skipped(
        cls,
        *,
        reason: str = "already_processed",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "TaskResult":
        meta = dict(metadata) if metadata is not None else {}
        meta.setdefault("reason", reason)
        return cls(
            outcome=TaskOutcome.SKIPPED_IDEMPOTENT,
            metadata=meta,
        )


@dataclass(frozen=True)
class DeliveryAction:
    ack: bool
    requeue: bool = False
    publish_queue: Optional[str] = None
    publish_message: Optional[Dict[str, Any]] = None
    publish_declare: bool = True
    outcome: TaskOutcome = TaskOutcome.SUCCESS
    video_id: Optional[str] = None
    attempt: int = 1
    error_type: Optional[str] = None
    error_message: Optional[str] = None


class PipelineError(Exception):
    """Base exception for media-pipeline reliability controls."""


class DatabaseError(PipelineError):
    """Raised when a database operation fails."""


class RecordNotFoundError(DatabaseError):
    """Raised when a target record does not exist in the database."""


class InvalidStateTransitionError(DatabaseError):
    """Raised when a monotonic status update is rejected due to current state."""


class ValidationError(PipelineError):
    """Raised when payload or model output validation fails."""


class PreconditionError(PipelineError):
    """Raised when required local inputs or environment preconditions are missing."""


class UncertainSideEffectError(PipelineError):
    """Raised when an external operation with side effects fails in an uncertain state."""


class MessagePublishError(PipelineError):
    """Raised when RabbitMQ fails to accept or confirm a published message."""


class RateLimiterUnavailableError(PipelineError):
    """Raised when the shared rate limiter backend is unavailable."""
