import pytest

from nullion.agent_turn.context import _weather_forecast_preview


@pytest.mark.parametrize("location", [
    "Providence", {"name": "Providence", "latitude": 41.8, "longitude": -71.4},
    {"latitude": 41.8, "longitude": -71.4}, {}, None,
])
def test_location_shape_does_not_erase_current_weather(location):
    current = {"temperature": 36.3}
    packet = _weather_forecast_preview({"location": location, "current": current,
        "source_url": "https://example.test/forecast"})
    assert packet["current"] == current
    if location:
        assert packet["location"] == location
