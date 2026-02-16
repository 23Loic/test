"""Etape 1 : Ingestion du backbone taxonomique GBIF.

Telecharge le fichier TSV compresse (~2 GB), valide le mapping des colonnes
contre des taxons de reference, puis filtre en streaming pour ne garder que
les taxons pertinents (Animalia classes a risque + Plantae Tracheophyta).

Le streaming evite de charger les ~10 GB decompresses en memoire.
Les synonymes sont conserves avec reference vers le taxon accepte.
"""

import gzip
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import structlog

from config.settings import settings
from etl.core.io_utils import write_parquet_atomic

logger = structlog.get_logger()

BACKBONE_COLUMNS = [
    "col00", "col01", "col02", "col03", "col04",
    "col05", "col06", "col07", "col08", "col09",
    "col10", "col11", "col12", "col13", "col14",
    "col15", "col16", "col17", "col18", "col19",
    "col20", "col21", "col22", "col23", "col24",
    "col25", "col26", "col27", "col28", "col29",
]

# Schema de sortie pour les fichiers Parquet backbone
BACKBONE_SCHEMA = pa.schema([
    ("taxon_id", pa.int64()),
    ("scientific_name", pa.utf8()),
    ("canonical_name", pa.utf8()),
    ("kingdom_id", pa.utf8()),
    ("phylum_name", pa.utf8()),
    ("class_name", pa.utf8()),
    ("taxon_rank", pa.utf8()),
    ("taxonomic_status", pa.utf8()),
])


def _download_backbone(dest: Path) -> None:
    """Telecharge le backbone si absent ou tronque.

    Utilise un telechargement synchrone (le fichier fait ~2 GB, un seul appel).
    La validation de taille protege contre les telechargements incomplets.
    """
    if dest.exists():
        size = dest.stat().st_size
        if size >= settings.gbif_backbone_min_size:
            logger.info("backbone_already_downloaded", size=size)
            return
        logger.warning("backbone_file_too_small", size=size, expected_min=settings.gbif_backbone_min_size)
        dest.unlink()

    logger.info("backbone_download_start", url=settings.gbif_backbone_url)

    import urllib.request
    tmp_path = dest.with_suffix(".tmp")
    try:
        urllib.request.urlretrieve(settings.gbif_backbone_url, str(tmp_path))
        size = tmp_path.stat().st_size
        if size < settings.gbif_backbone_min_size:
            raise RuntimeError(
                f"Downloaded backbone too small: {size} bytes "
                f"(expected >= {settings.gbif_backbone_min_size})"
            )
        os.replace(str(tmp_path), str(dest))
        logger.info("backbone_download_complete", size=size)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _validate_column_mapping(gz_path: Path) -> None:
    """Valide le mapping des colonnes en verifiant des taxons connus.

    Ouvre le fichier, lit les premieres lignes, et cherche les taxon_ids
    de reference. Si le mapping ne correspond pas, le pipeline s'arrete
    immediatement plutot que d'ingerer des donnees corrompues.
    """
    probes = settings.validation_probes
    probe_ids = set(probes.keys())
    found: dict[str, dict[str, str]] = {}

    col_map = {
        "col_class_name": settings.col_class_name,
        "col_phylum_name": settings.col_phylum_name,
    }

    logger.info("backbone_validation_start", probe_ids=list(probe_ids))

    with gzip.open(gz_path, "rt", encoding="utf-8", errors="replace") as f:
        for i, line in enumerate(f):
            if i > 500_000:
                break
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 25:
                continue
            taxon_id = parts[settings.col_taxon_id]
            if taxon_id in probe_ids:
                row_data = {}
                for field_name, col_idx in col_map.items():
                    row_data[field_name] = parts[col_idx] if col_idx < len(parts) else ""
                found[taxon_id] = row_data

            if len(found) == len(probe_ids):
                break

    for tid, expected in probes.items():
        if tid not in found:
            raise RuntimeError(
                f"Validation failed: taxon_id {tid} not found in first 500K lines. "
                f"Column mapping may be incorrect or backbone format has changed."
            )
        for field, expected_value in expected.items():
            actual = found[tid].get(field, "")
            if actual != expected_value:
                raise RuntimeError(
                    f"Validation failed: taxon_id {tid}, field {field}: "
                    f"expected '{expected_value}', got '{actual}'. "
                    f"Column mapping is incorrect."
                )

    logger.info("backbone_validation_passed")


def _parse_row(parts: list[str]) -> dict | None:
    """Extrait les champs utiles d'une ligne TSV. Retourne None si invalide."""
    if len(parts) < 25:
        return None
    taxon_id_raw = parts[settings.col_taxon_id]
    if not taxon_id_raw.isdigit():
        return None
    return {
        "taxon_id": int(taxon_id_raw),
        "scientific_name": parts[settings.col_scientific_name],
        "canonical_name": parts[settings.col_canonical_name],
        "kingdom_id": parts[settings.col_kingdom_id],
        "phylum_name": parts[settings.col_phylum_name],
        "class_name": parts[settings.col_class_name],
        "taxon_rank": parts[settings.col_taxon_rank],
        "taxonomic_status": parts[settings.col_taxonomic_status],
    }


def _stream_and_filter(gz_path: Path) -> tuple[list[dict], list[dict]]:
    """Lit le backbone en streaming et filtre les taxons pertinents.

    Retourne deux listes : (animalia_records, plantae_records).
    Conserve les taxons accepted ET synonymes (utile pour le chatbot).
    """
    animalia: list[dict] = []
    plantae: list[dict] = []
    total_lines = 0
    kept = 0

    logger.info("backbone_filter_start")

    with gzip.open(gz_path, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            total_lines += 1
            parts = line.rstrip("\n").split("\t")
            row = _parse_row(parts)
            if row is None:
                continue

            kingdom = row["kingdom_id"]

            if kingdom == settings.animalia_kingdom_id:
                if row["class_name"] in settings.animalia_risk_classes:
                    animalia.append(row)
                    kept += 1

            elif kingdom == settings.plantae_kingdom_id:
                if row["phylum_name"] == settings.plantae_phylum:
                    plantae.append(row)
                    kept += 1

            if total_lines % 2_000_000 == 0:
                logger.info(
                    "backbone_progress",
                    lines_read=total_lines,
                    kept=kept,
                    animalia=len(animalia),
                    plantae=len(plantae),
                )

    logger.info(
        "backbone_filter_complete",
        total_lines=total_lines,
        animalia=len(animalia),
        plantae=len(plantae),
    )
    return animalia, plantae


def _to_arrow_table(records: list[dict]) -> pa.Table:
    """Convertit une liste de dicts en Table PyArrow avec le schema backbone."""
    return pa.Table.from_pylist(records, schema=BACKBONE_SCHEMA)


def run_backbone_ingestion(sample_size: int = 0) -> tuple[Path, Path]:
    """Point d'entree de l'ingestion backbone.

    Retourne les chemins des fichiers Parquet generes (animalia, plantae).
    Si sample_size > 0, utilise DuckDB pour echantillonner aleatoirement.
    """
    settings.ensure_dirs()
    gz_path = settings.raw_dir / "backbone_simple.txt.gz"

    _download_backbone(gz_path)
    _validate_column_mapping(gz_path)
    animalia_records, plantae_records = _stream_and_filter(gz_path)

    # Echantillonnage aleatoire si demande (via DuckDB pour ORDER BY RANDOM)
    if sample_size > 0:
        animalia_records = _sample_records(animalia_records, sample_size // 2)
        plantae_records = _sample_records(plantae_records, sample_size // 2)

    animalia_path = settings.bronze_dir / "backbone_animalia.parquet"
    plantae_path = settings.bronze_dir / "backbone_plantae.parquet"

    write_parquet_atomic(_to_arrow_table(animalia_records), animalia_path)
    write_parquet_atomic(_to_arrow_table(plantae_records), plantae_path)

    return animalia_path, plantae_path


def _sample_records(records: list[dict], n: int) -> list[dict]:
    """Echantillonne n records aleatoirement via DuckDB (evite le biais sequentiel)."""
    if n <= 0 or len(records) <= n:
        return records

    table = _to_arrow_table(records)
    con = duckdb.connect()
    con.register("taxa", table)
    result = con.execute(f"SELECT * FROM taxa ORDER BY RANDOM() LIMIT {n}").arrow()
    con.close()
    return result.to_pylist()
