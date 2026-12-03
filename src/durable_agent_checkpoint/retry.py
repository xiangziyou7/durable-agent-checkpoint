"""Deterministic retry schedules and journaled attempt records."""

import builtins
import math
from typing import Annotated

from pydantic import Field, FiniteFloat, PlainSerializer, WithJsonSchema, field_validator

from ._core import CheckpointError, CheckpointModel, sha256_canonical


class TransientStepError(CheckpointError):
    """The receiver reports a temporary failure."""


class RetryExhaustedError(CheckpointError):
    """The persistent step attempt budget has been consumed."""


def _exception_names(types: tuple[type[Exception], ...]) -> list[str]:
    return [f"{cls.__module__}.{cls.__qualname__}" for cls in types]


class RetryPolicy(CheckpointModel):
    max_attempts: int = Field(default=3, ge=1, strict=True)
    initial_delay_seconds: FiniteFloat = Field(default=1.0, ge=0)
    backoff_multiplier: FiniteFloat = Field(default=2.0, ge=1)
    max_delay_seconds: FiniteFloat = Field(default=60.0, ge=0)
    seed: int | None = None
    retryable_exceptions: Annotated[
        tuple[type[Exception], ...],
        WithJsonSchema({"type": "array", "items": {"type": "string"}}),
        PlainSerializer(_exception_names, when_used="json"),
    ] = Field(default_factory=lambda: (TransientStepError,))

    @field_validator("retryable_exceptions", mode="before")
    @classmethod
    def _decode_names(cls, value: object) -> object:
        if not isinstance(value, (tuple, list)):
            return value
        known = {
            f"builtins.{name}": obj
            for name, obj in vars(builtins).items()
            if isinstance(obj, type) and issubclass(obj, Exception)
        }
        known[_exception_names((TransientStepError,))[0]] = TransientStepError
        return tuple(known.get(item, item) if isinstance(item, str) else item for item in value)

    def delay_for(self, attempt: int) -> float:
        """Delay following a numbered failure. Seeded equal jitter stays within the cap."""
        if attempt < 1:
            raise ValueError("attempt numbers start at one")
        if not self.initial_delay_seconds or not self.max_delay_seconds:
            return 0.0
        try:
            delay = min(
                self.max_delay_seconds,
                self.initial_delay_seconds * self.backoff_multiplier ** (attempt - 1),
            )
        except OverflowError:
            delay = self.max_delay_seconds
        if self.seed is not None:
            bits = int(sha256_canonical([self.seed, attempt])[:13], 16)
            delay *= 0.5 + bits / 2**53
        return float(delay)

    def permits(self, exc: Exception) -> bool:
        if isinstance(exc, CheckpointError) and not isinstance(exc, TransientStepError):
            return False
        return isinstance(exc, self.retryable_exceptions)


class RetryAttempt(CheckpointModel):
    attempt: int = Field(ge=1)
    policy_sha256: str
    started_at: FiniteFloat
    error_code: str | None = None
    delay_seconds: FiniteFloat = Field(default=0, ge=0)
    retry_at: FiniteFloat | None = None

    def failed(self, exc: Exception, now: float, delay: float) -> "RetryAttempt":
        deadline = now + delay
        if not math.isfinite(deadline):
            raise ValueError("retry deadline must be finite")
        return self.model_copy(
            update={
                "error_code": type(exc).__name__,
                "delay_seconds": delay,
                "retry_at": deadline,
            }
        )
