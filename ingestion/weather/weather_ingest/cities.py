"""Cities served by the platform (same list as the menu validation) and their coordinates."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class City:
    name: str
    latitude: float
    longitude: float


CITIES: tuple[City, ...] = (
    City("Chennai", 13.0827, 80.2707),
    City("Bengaluru", 12.9716, 77.5946),
    City("Mumbai", 19.0760, 72.8777),
    City("Delhi", 28.6139, 77.2090),
    City("Hyderabad", 17.3850, 78.4867),
    City("Pune", 18.5204, 73.8567),
    City("Kolkata", 22.5726, 88.3639),
)
