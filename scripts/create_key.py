"""Create or update a virtual key: python scripts/create_key.py <key> <owner> [rpm=60] [budget_usd=10]
Uses REDIS_URL / DATABASE_URL like llm_bridge.main."""
import asyncio, os, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
from llm_bridge.store import Store


async def main(key, owner, rpm="60", budget="10"):
    s = Store(os.environ.get("REDIS_URL", "redis://localhost:56379/0"),
              os.environ.get("DATABASE_URL", "postgresql://bridge:bridge@localhost:55432/bridge"))
    await s.start()
    await s.create_key(key, owner, int(rpm), float(budget))
    await s.close()
    print(f"key for {owner}: rpm={rpm} budget=${budget}")

asyncio.run(main(*sys.argv[1:]))
