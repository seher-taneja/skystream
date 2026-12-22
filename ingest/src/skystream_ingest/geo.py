"""Bounding boxes and what OpenSky charges for them."""

from dataclasses import dataclass


@dataclass(frozen=True)
class BoundingBox:
    """A latitude/longitude box in degrees, in OpenSky's parameter order."""

    lamin: float
    lomin: float
    lamax: float
    lomax: float

    def __post_init__(self) -> None:
        if not (-90 <= self.lamin < self.lamax <= 90):
            raise ValueError("invalid bounding box: need -90 <= lamin < lamax <= 90")
        if not (-180 <= self.lomin < self.lomax <= 180):
            raise ValueError("invalid bounding box: need -180 <= lomin < lomax <= 180")

    @property
    def area_sq_deg(self) -> float:
        return (self.lamax - self.lamin) * (self.lomax - self.lomin)

    @property
    def credit_cost(self) -> int:
        """Credits one /states/all call costs, from OpenSky's area table."""
        area = self.area_sq_deg
        if area <= 25:
            return 1
        if area <= 100:
            return 2
        if area <= 400:
            return 3
        return 4

    def as_params(self) -> dict[str, str]:
        return {
            "lamin": str(self.lamin),
            "lomin": str(self.lomin),
            "lamax": str(self.lamax),
            "lomax": str(self.lomax),
        }


# A whole-world request has no box and always costs 4 credits.
WORLD_CREDIT_COST = 4
