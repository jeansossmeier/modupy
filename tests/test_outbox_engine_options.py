"""The engine modupy builds from a PostgreSQL or MySQL ``outbox_url``."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from modulith.adapters import postgres_outbox
from modulith.adapters.db_broker import DatabaseBroker
from modulith.builtin import outbox
from modulith.runtime import _runtime

_URL = "postgresql+asyncpg://app@127.0.0.1:1/app"


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    for module in (_runtime, outbox, postgres_outbox):
        module._reset_for_testing()
    yield
    for module in (_runtime, outbox, postgres_outbox):
        module._reset_for_testing()


@pytest.mark.parametrize(
    ("options", "pre_ping"),
    [({}, True), ({"pool_pre_ping": True}, True), ({"pool_pre_ping": False}, False)],
)
def test_outbox_pool_pre_ping_turns_the_connection_check_off(
    make_fake_app: Any, options: dict[str, Any], pre_ping: bool
) -> None:
    """The outbox engine pools connections as the database broker's engine
    does, testing one at checkout unless ``outbox_options.pool_pre_ping`` is
    false. Before, no setting could turn the test off."""
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    make_fake_app({"orders": ""})
    _runtime.configure(
        package="fakeapp", outbox="postgres", outbox_url=_URL, outbox_options=options
    )
    _runtime.ensure_bootstrapped()
    assert _runtime._owned_outbox is not None
    _, engine = _runtime._owned_outbox
    broker = DatabaseBroker(_URL)
    try:
        pool = engine.sync_engine.pool
        assert pool._pre_ping is pre_ping
        assert type(pool) is type(broker.engine.sync_engine.pool)
    finally:
        engine.sync_engine.dispose()
        broker.engine.sync_engine.dispose()
