"""Small transport-neutral models used by the backpressure pipeline."""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any

@dataclass(slots=True)
class FeedEvent:
    event_id: str
    payload: dict[str, Any]
    received_at: float
    attempts: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_orbistats_message(cls, message: dict[str, Any], received_at: float) -> "FeedEvent":
        """Convert the documented message envelope without assuming sport-specific fields."""
        data = message.get("data") or {}
        event_id = data.get("orbistatsId")
        if not event_id:
            raise ValueError("Orbistats message data.orbistatsId is required")
        return cls(event_id=str(event_id), payload=data, received_at=received_at,
                   metadata={"message_id": message.get("id")})
