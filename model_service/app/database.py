"""Database engine and session (connection string from the DATABASE_URL env var)."""

import os

from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("The DATABASE_URL environment variable is required")

# pool_pre_ping: transparently reconnect after a PostgreSQL restart.
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_db():
    """Yield one database session per request and always close it (FastAPI dependency)."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
