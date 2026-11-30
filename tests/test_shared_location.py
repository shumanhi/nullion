import pytest

from nullion.shared_location import SharedLocation


@pytest.mark.parametrize("payload", [
    None,
    {"latitude": 0},
    {"latitude": True, "longitude": 0},
    {"latitude": "40.0", "longitude": 0},
    {"latitude": float("nan"), "longitude": 0},
    {"latitude": 0, "longitude": float("inf")},
    {"latitude": 90.01, "longitude": 0},
    {"latitude": 0, "longitude": -180.01},
])
def test_shared_location_rejects_invalid_coordinates(payload):
    assert SharedLocation.from_payload(payload) is None


def test_shared_location_accepts_zero_and_signed_coordinates_without_exposing_them_in_repr():
    location = SharedLocation.from_payload({"latitude": 0, "longitude": -73.123456})
    assert location == SharedLocation(latitude=0, longitude=-73.123456)
    assert "latitude 0.000000, longitude -73.123456" in location.turn_context()
    assert "-73.123456" not in repr(location)
