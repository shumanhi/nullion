"""The timing record holds how much of the plan's limits is used, and nothing else from the reply's headers."""
import pytest

from nullion.model_clients import _used_allowance


@pytest.mark.parametrize("headers, used", [
    ({"x-codex-primary-used-percent": "12.5", "x-codex-primary-window-minutes": "10080", "set-cookie": "secret"},
     {"primary_used_percent": 12.5, "primary_window_minutes": 10080.0}),
    ({"x-codex-secondary-used-percent": "nan", "x-codex-primary-used-percent": "viel"}, {}), ({}, {})])
def test_only_the_used_share_is_kept(headers, used):
    assert _used_allowance(headers) == used
