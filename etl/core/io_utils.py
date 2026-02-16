"""Utilitaires d'entree/sortie.

Fournit des ecritures atomiques (pattern temp file + rename) pour eviter
les fichiers corrompus en cas de crash mid-write, et des helpers pour
l'ecriture Parquet avec compression ZSTD.
"""

import os
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

logger = structlog.get_logger()


def write_parquet_atomic(table: pa.Table, dest: Path) -> None:
    """Ecrit une Table PyArrow en Parquet ZSTD de facon atomique.

    Le fichier est d'abord ecrit dans un fichier temporaire dans le meme
    repertoire, puis renomme. Cela garantit que le fichier final est toujours
    complet et valide, meme en cas de crash.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        suffix=".parquet.tmp", dir=str(dest.parent)
    )
    try:
        os.close(fd)
        pq.write_table(
            table,
            tmp_path,
            compression="zstd",
            compression_level=3,
        )
        os.replace(tmp_path, str(dest))
        logger.info("parquet_written", path=str(dest), rows=table.num_rows)
    except Exception:
        # Nettoyage du fichier temporaire en cas d'erreur
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def append_parquet_batch(
    records: list[dict], schema: pa.Schema, dest: Path
) -> None:
    """Convertit une liste de dicts en Table PyArrow et ecrit en Parquet atomique.

    Pratique pour les appels incrementaux : on accumule des records en memoire
    puis on ecrit un batch d'un coup.
    """
    if not records:
        return
    table = pa.Table.from_pylist(records, schema=schema)
    write_parquet_atomic(table, dest)


def safe_str(value: object) -> str:
    """Convertit une valeur en string UTF-8, gerant les cas None et bytes."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)
