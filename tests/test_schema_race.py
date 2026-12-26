import asyncio, os, uuid

import psycopg, pytest

from conftest import PG, REDIS
from llm_bridge.store import Store


async def test_replicas_starting_together_on_an_empty_database():
    name = "race_" + uuid.uuid4().hex
    try:
        admin = await psycopg.AsyncConnection.connect(PG, autocommit=True, connect_timeout=2)
    except psycopg.OperationalError:
        if os.getenv("REQUIRE_SERVICES"):
            raise
        pytest.skip("needs Postgres")
    async with admin:
        await admin.execute(f"CREATE DATABASE {name}")
        stores = [Store(REDIS, PG.rsplit("/", 1)[0] + "/" + name, 2) for _ in range(8)]
        try:
            await asyncio.gather(*(s.start() for s in stores))
        finally:
            await asyncio.gather(*(s.close() for s in stores), return_exceptions=True)
            await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
