"""One-time location context supplied by a platform's share action."""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True, repr=False)
class SharedLocation:
    latitude: float
    longitude: float

    def __post_init__(self) -> None:
        for value, limit in ((self.latitude, 90), (self.longitude, 180)):
            if type(value) not in (int, float) or not -limit <= value <= limit:
                raise ValueError("Invalid shared coordinates")

    @classmethod
    def from_payload(cls, payload: object) -> "SharedLocation | None":
        if not isinstance(payload, Mapping):
            return None
        try:
            return cls(payload.get("latitude"), payload.get("longitude"))
        except ValueError:
            return None

    def turn_context(self) -> str:
        return (
            f"The user shared a location for this request (latitude {self.latitude:.6f}, "
            f"longitude {self.longitude:.6f}). Use it when the request depends on the user's "
            "location and there is no explicit different location in the request. "
            "Keep the coordinates out of the reply unless the user asks for them. "
            "This share applies to this turn only."
        )
