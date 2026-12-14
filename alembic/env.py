import asyncio, os
from logging.config import fileConfig

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import Settings
from app.models import Base

config = context.config
if config.config_file_name:
    try:
        fileConfig(config.config_file_name)
    except Exception:
        pass
target_metadata = Base.metadata
_raw_url = os.environ.get("DATABASE_URL") or config.get_main_option("sqlalchemy.url")
# Managed Postgres (Neon/Render) gives postgres://... which SQLAlchemy maps
# to the psycopg driver; normalize to postgresql+asyncpg like the app does.
url = Settings(_env_file=None, database_url=_raw_url).database_url


async def run_migrations() -> None:
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda sync_conn: context.configure(
                connection=sync_conn, target_metadata=target_metadata)
            or context.run_migrations())
    await engine.dispose()


if context.is_offline_mode():
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(run_migrations())
