"""Core enums for Project Nullion configuration."""

from enum import Enum


class TeamMode(str, Enum):
    LEAN = "lean"
    STANDARD = "standard"
    HIGH_ASSURANCE = "high_assurance"


class VisibilityMode(str, Enum):
    OFF = "off"
    MINIMAL = "minimal"
    STANDARD = "standard"
    VERBOSE = "verbose"
