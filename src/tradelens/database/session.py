"""PostgreSQL engine and transaction session management."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from tradelens.common.settings import Settings, load_settings


def resolve_database_url(
    database_url: str | None = None,
    settings: Settings | None = None,
) -> str:
    """Resolve PostgreSQL SQLAlchemy URL without logging credentials."""
    if database_url:
        return database_url
    cfg = settings or load_settings()
    return cfg.database_url.get_secret_value()


def create_db_engine(
    database_url: str | None = None,
    *,
    settings: Settings | None = None,
    schema: str | None = None,
    echo: bool = False,
) -> Engine:
    """Create a SQLAlchemy 2.x engine optionally bound to an isolated schema search_path."""
    url = resolve_database_url(database_url=database_url, settings=settings)
    connect_args: dict[str, str] = {}
    if schema:
        if not schema.replace("_", "").isalnum():
            raise ValueError(f"Unsafe schema identifier: {schema!r}")
        connect_args["options"] = f"-csearch_path={schema}"

    return create_engine(url, echo=echo, pool_pre_ping=True, connect_args=connect_args)


@contextmanager
def session_scope(engine: Engine) -> Iterator[Session]:
    """Provide a transactional SQLAlchemy session with automatic commit/rollback."""
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def verify_connection(engine: Engine) -> tuple[str, str, str]:
    """Execute a lightweight connectivity check returning (version, user, database)."""
    with engine.connect() as conn:
        row = conn.execute(text("SELECT version(), current_user, current_database()")).one()
        return str(row[0]), str(row[1]), str(row[2])
