"""The README figures cannot drift from the code or the committed data."""
import json

import pytest

from memstore import MemoryStore
from scripts import figures, record_failover


@pytest.mark.asyncio
async def test_recorded_failover_run_reproduces():
    assert await record_failover.run(MemoryStore()) == json.loads(record_failover.OUT.read_text())


def test_committed_figures_match_their_data():
    for source, target, draw in figures.FIGURES:
        assert (figures.DOCS / target).read_text() == draw(json.loads((figures.DOCS / source).read_text())), target
