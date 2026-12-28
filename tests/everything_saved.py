"""Read a whole saved store in a test. A normal start leaves the old history in the database."""
from types import SimpleNamespace
from unittest.mock import patch

from nullion import runtime_persistence


def everything_saved(path):
    with patch.object(runtime_persistence, 'loaded_rows', lambda collection: ('1', ())):
        return runtime_persistence.load_runtime_store(path)


def runtime_with_everything_saved(path):
    return SimpleNamespace(store=everything_saved(path))
