"""Real LangGraph executor, SQLite and review; external provider is scripted."""
import json
import os

import pytest

from tests.e2e.test_universal_outcome_review_boundary import ReasoningProvider, runtime_and_registry, text

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


def call(name, arguments, ident):
    return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':str(ident),'name':name,'input':arguments}]}
