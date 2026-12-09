"""Database backend factory."""

from __future__ import annotations

from ..exceptions import DatabaseConnectionError
from .base import DatabaseBackend
from .mongodb import MongoDBBackend


def get_backend(
    connection_string: str,
    *,
    validate_connection: bool = True,
    ensure_indexes: bool = True,
) -> DatabaseBackend:
    """Return a concrete backend adapter for MongoDB or PostgreSQL."""
    if connection_string.startswith(("mongodb://", "mongodb+srv://")):
        return MongoDBBackend(
            connection_string,
            validate_connection=validate_connection,
            ensure_indexes=ensure_indexes,
        )
    if connection_string.startswith(("postgresql://", "postgres://")):
        from .postgres import PostgresBackend

        return PostgresBackend(
            connection_string,
            validate_connection=validate_connection,
            ensure_indexes=ensure_indexes,
        )
    raise DatabaseConnectionError(
        "Unsupported database URL. Set MDWF_DB_URL to a MongoDB (mongodb://...) "
        "or PostgreSQL (postgresql://...) connection string."
    )


__all__ = ["DatabaseBackend", "MongoDBBackend", "get_backend"]
