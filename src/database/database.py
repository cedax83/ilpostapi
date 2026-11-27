import os
import sys
from pathlib import Path

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy import inspect, text

from utils.logging import get_logger
from .models import Base, Podcast, Episode

logger = get_logger(__name__)

DB_DIR = os.getenv("DB_DIR", "/data")
DB_NAME = "podcasts.db"


def check_database_directory():
    """Controlla e prepara la directory del database."""
    db_path = Path(DB_DIR)

    if not db_path.exists():
        try:
            db_path.mkdir(parents=True, exist_ok=True)
            logger.info(f"Directory {DB_DIR} creata con successo")
        except Exception as e:
            logger.error(f"Impossibile creare la directory {DB_DIR}: {e}")
            sys.exit(1)

    try:
        test_file = db_path / ".write_test"
        test_file.touch()
        test_file.unlink()
        logger.info(f"Permessi di scrittura verificati in {DB_DIR}")
    except Exception as e:
        logger.error(f"Permessi di scrittura insufficienti in {DB_DIR}: {e}")
        sys.exit(1)


def get_database_url():
    """Costruisce l'URL del database."""
    db_path = Path(DB_DIR) / DB_NAME
    return f"sqlite+aiosqlite:///{db_path}"


check_database_directory()

engine = create_async_engine(
    get_database_url(),
    echo=False,
    poolclass=NullPool,
    connect_args={
        "check_same_thread": False,
        "timeout": 30,
    },
)

AsyncSessionLocal = sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)


def _fill_new_column(sync_conn, table, column):
    """Riempie con il valore predefinito una colonna appena aggiunta."""
    default = column.default
    if default is None:
        return
    quoted_table = sync_conn.dialect.identifier_preparer.quote(table.name)
    quoted_col = sync_conn.dialect.identifier_preparer.quote(column.name)
    if default.is_callable:
        # Un valore per riga (es. rss_token casuale e univoco)
        pk = list(table.primary_key.columns)[0]
        quoted_pk = sync_conn.dialect.identifier_preparer.quote(pk.name)
        rows = sync_conn.execute(
            text(f"SELECT {quoted_pk} FROM {quoted_table} WHERE {quoted_col} IS NULL")
        ).fetchall()
        for (row_id,) in rows:
            sync_conn.execute(
                text(f"UPDATE {quoted_table} SET {quoted_col} = :v WHERE {quoted_pk} = :id"),
                {"v": default.arg(None), "id": row_id},
            )
    elif default.is_scalar:
        sync_conn.execute(
            text(f"UPDATE {quoted_table} SET {quoted_col} = :v WHERE {quoted_col} IS NULL"),
            {"v": default.arg},
        )


def _upgrade_schema(sync_conn):
    """Porta lo schema del DB al modello senza perdere dati.

    - crea le tabelle mancanti (con i loro indici);
    - aggiunge le colonne mancanti con ALTER TABLE ADD COLUMN e le riempie
      con il valore predefinito del modello;
    - crea gli indici mancanti delle tabelle esistenti.

    Non cancella mai tabelle, colonne o righe. Le colonne in più nel DB
    (rimosse dal modello) restano e vengono ignorate.
    """
    inspector = inspect(sync_conn)
    existing_tables = set(inspector.get_table_names())

    # Tabelle nuove: create_all salta quelle che esistono già
    Base.metadata.create_all(sync_conn)

    preparer = sync_conn.dialect.identifier_preparer
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            continue  # appena creata, è già completa

        existing_cols = {c["name"] for c in inspector.get_columns(table.name)}
        for column in table.columns:
            if column.name in existing_cols:
                continue
            col_type = column.type.compile(dialect=sync_conn.dialect)
            # SQLite non permette di aggiungere colonne NOT NULL senza default
            # o UNIQUE: la colonna nasce nullable, il vincolo di unicità
            # arriva con l'indice qui sotto.
            sync_conn.execute(
                text(
                    f"ALTER TABLE {preparer.quote(table.name)} "
                    f"ADD COLUMN {preparer.quote(column.name)} {col_type}"
                )
            )
            _fill_new_column(sync_conn, table, column)
            logger.info(f"Aggiunta colonna {table.name}.{column.name}")

            if column.unique and not column.index:
                sync_conn.execute(
                    text(
                        f"CREATE UNIQUE INDEX IF NOT EXISTS "
                        f"{preparer.quote(f'uq_{table.name}_{column.name}')} "
                        f"ON {preparer.quote(table.name)} ({preparer.quote(column.name)})"
                    )
                )

        for index in table.indexes:
            index.create(sync_conn, checkfirst=True)


async def init_db():
    """Inizializza il database e ne aggiorna lo schema senza perdere dati."""
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_upgrade_schema)
        logger.info("Database pronto")
    except Exception as e:
        logger.error(f"Errore inizializzazione database: {e}")
        raise


async def get_db():
    """Dependency per ottenere una sessione del database."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()
