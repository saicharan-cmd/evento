import asyncio
from .kafka_client import run_worker

if __name__ == "__main__":
    asyncio.run(run_worker())
