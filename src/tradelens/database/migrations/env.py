"""Alembic migration environment supporting dynamic settings URL and schema isolation."""

from logging.config import fileConfig

from alembic import context

from tradelens.database.models import Base
from tradelens.database.session import create_db_engine, resolve_database_url

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = Base.metadata


def _get_url_and_schema() -> tuple[str, str | None]:
    x_args = context.get_x_argument(as_dictionary=True)
    schema = x_args.get("schema") or config.get_main_option("tradelens.schema")
    raw_url = config.get_main_option("sqlalchemy.url")
    url = resolve_database_url(database_url=raw_url or None)
    return url, schema or None


def run_migrations_offline() -> None:
    """Run migrations in offline SQL generation mode."""
    url, _ = _get_url_and_schema()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in online mode against configured PostgreSQL."""
    url, schema = _get_url_and_schema()
    engine = create_db_engine(database_url=url, schema=schema)
    try:
        with engine.connect() as connection:
            configure_kwargs: dict[str, object] = {
                "connection": connection,
                "target_metadata": target_metadata,
            }
            if schema:
                configure_kwargs["version_table_schema"] = schema
            context.configure(**configure_kwargs)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
