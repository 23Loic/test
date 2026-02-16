"""Etape 1 : Ingestion du backbone taxonomique GBIF.

Telecharge le Darwin Core Archive (backbone.zip, ~700 MB) qui contient
un fichier Taxon.tsv AVEC headers. Cela elimine le mapping empirique
des colonnes et rend le pipeline robuste aux changements de format.

Apres extraction, le TSV est lu en streaming et filtre pour ne garder que
les taxons pertinents (Animalia classes a risque + Plantae Tracheophyta).
Les synonymes sont conserves avec reference vers le taxon accepte.
"""

import os
import zipfile
from pathlib import Path

import duckdb
import pyarrow as pa
import structlog

from config.settings import settings
from etl.core.io_utils import write_parquet_atomic

logger = structlog.get_logger()

# Schema de sortie pour les fichiers Parquet backbone
BACKBONE_SCHEMA = pa.schema([
    ("taxon_id", pa.int64()),
    ("scientific_name", pa.utf8()),
    ("canonical_name", pa.utf8()),
    ("kingdom", pa.utf8()),
    ("phylum", pa.utf8()),
    ("class_name", pa.utf8()),
    ("taxon_rank", pa.utf8()),
    ("taxonomic_status", pa.utf8()),
])


def _download_backbone(dest: Path) -> None:
    """Telecharge le backbone si absent. Pas de validation de taille (< 1 GB)."""
    if dest.exists() and dest.stat().st_size > 0:
        logger.info("backbone_already_downloaded", size=dest.stat().st_size)
        return

    logger.info("backbone_download_start", url=settings.gbif_backbone_url)

    import urllib.request
    tmp_path = dest.with_suffix(".tmp")
    try:
        urllib.request.urlretrieve(settings.gbif_backbone_url, str(tmp_path))
        os.replace(str(tmp_path), str(dest))
        logger.info("backbone_download_complete", size=dest.stat().st_size)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _extract_taxon_tsv(zip_path: Path, dest: Path) -> None:
    """Extrait Taxon.tsv du backbone.zip si pas deja fait."""
    if dest.exists() and dest.stat().st_size > 0:
        logger.info("taxon_tsv_already_extracted")
        return

    logger.info("taxon_tsv_extraction_start")
    with zipfile.ZipFile(zip_path, "r") as zf:
        # Chercher le fichier Taxon.tsv dans l'archive
        tsv_name = None
        for name in zf.namelist():
            basename = name.rsplit("/", 1)[-1].lower()
            if basename in ("taxon.tsv", "taxon.txt"):
                tsv_name = name
                break

        if tsv_name is None:
            available = zf.namelist()[:20]
            raise RuntimeError(
                f"Taxon.tsv not found in backbone.zip. "
                f"Available files (first 20): {available}"
            )

        tmp = dest.with_suffix(".tmp")
        with zf.open(tsv_name) as src, open(tmp, "wb") as dst:
            while True:
                chunk = src.read(1024 * 256)
                if not chunk:
                    break
                dst.write(chunk)
        os.replace(str(tmp), str(dest))
        logger.info(
            "taxon_tsv_extracted",
            source=tsv_name,
            size=dest.stat().st_size,
        )


def _validate_headers(tsv_path: Path) -> dict[str, int]:
    """Lit la premiere ligne du TSV et retourne le mapping nom->index.

    Verifie que toutes les colonnes attendues sont presentes.
    Arret immediat si une colonne manque.
    """
    with open(tsv_path, "r", encoding="utf-8", errors="replace") as f:
        header_line = f.readline().rstrip("\n")

    columns = header_line.split("\t")
    col_index = {name: i for i, name in enumerate(columns)}

    required = [
        settings.col_taxon_id,
        settings.col_scientific_name,
        settings.col_canonical_name,
        settings.col_kingdom,
        settings.col_phylum,
        settings.col_class,
        settings.col_taxon_rank,
        settings.col_taxonomic_status,
    ]

    missing = [c for c in required if c not in col_index]
    if missing:
        raise RuntimeError(
            f"Missing required columns in Taxon.tsv: {missing}. "
            f"Available columns: {list(col_index.keys())[:30]}"
        )

    logger.info("backbone_headers_validated", columns=len(columns))
    return col_index


def _validate_probes(tsv_path: Path, col_index: dict[str, int]) -> None:
    """Valide le contenu en verifiant des taxons de reference connus.

    Parcourt les premieres lignes pour trouver les taxon_ids de reference
    et verifier que les valeurs correspondent.
    """
    probes = settings.validation_probes
    probe_ids = set(probes.keys())
    found: dict[str, dict[str, str]] = {}

    id_col = col_index[settings.col_taxon_id]
    check_cols = {
        "col_class": col_index.get(settings.col_class),
        "col_phylum": col_index.get(settings.col_phylum),
    }

    with open(tsv_path, "r", encoding="utf-8", errors="replace") as f:
        f.readline()  # skip header
        for i, line in enumerate(f):
            if i > 500_000:
                break
            parts = line.rstrip("\n").split("\t")
            if len(parts) <= id_col:
                continue
            taxon_id = parts[id_col]
            if taxon_id in probe_ids:
                row_data = {}
                for field_name, idx in check_cols.items():
                    if idx is not None and idx < len(parts):
                        row_data[field_name] = parts[idx]
                found[taxon_id] = row_data
            if len(found) == len(probe_ids):
                break

    for tid, expected in probes.items():
        if tid not in found:
            raise RuntimeError(
                f"Validation failed: taxon_id {tid} not found in first 500K rows."
            )
        for field, expected_value in expected.items():
            actual = found[tid].get(field, "")
            if actual != expected_value:
                raise RuntimeError(
                    f"Validation failed: taxon_id {tid}, {field}: "
                    f"expected '{expected_value}', got '{actual}'."
                )

    logger.info("backbone_probes_validated")


def _parse_row(parts: list[str], col_index: dict[str, int]) -> dict | None:
    """Extrait les champs utiles d'une ligne TSV via le mapping de colonnes."""
    try:
        taxon_id_raw = parts[col_index[settings.col_taxon_id]]
        if not taxon_id_raw.isdigit():
            return None
        return {
            "taxon_id": int(taxon_id_raw),
            "scientific_name": parts[col_index[settings.col_scientific_name]],
            "canonical_name": parts[col_index[settings.col_canonical_name]],
            "kingdom": parts[col_index[settings.col_kingdom]],
            "phylum": parts[col_index[settings.col_phylum]],
            "class_name": parts[col_index[settings.col_class]],
            "taxon_rank": parts[col_index[settings.col_taxon_rank]],
            "taxonomic_status": parts[col_index[settings.col_taxonomic_status]],
        }
    except (IndexError, KeyError):
        return None


def _stream_and_filter(
    tsv_path: Path, col_index: dict[str, int]
) -> tuple[list[dict], list[dict]]:
    """Lit le TSV en streaming et filtre les taxons pertinents.

    Retourne deux listes : (animalia_records, plantae_records).
    """
    animalia: list[dict] = []
    plantae: list[dict] = []
    total_lines = 0
    kept = 0

    logger.info("backbone_filter_start")

    with open(tsv_path, "r", encoding="utf-8", errors="replace") as f:
        f.readline()  # skip header
        for line in f:
            total_lines += 1
            parts = line.rstrip("\n").split("\t")
            row = _parse_row(parts, col_index)
            if row is None:
                continue

            kingdom = row["kingdom"]

            if kingdom == settings.animalia_kingdom:
                if row["class_name"] in settings.animalia_risk_classes:
                    animalia.append(row)
                    kept += 1

            elif kingdom == settings.plantae_kingdom:
                if row["phylum"] == settings.plantae_phylum:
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


def run_backbone_ingestion(sample_size: int = 0) -> tuple[Path, Path]:
    """Point d'entree de l'ingestion backbone.

    1. Telecharge backbone.zip si absent
    2. Extrait Taxon.tsv
    3. Valide les headers et le contenu
    4. Filtre en streaming
    5. Ecrit les Parquet de sortie

    Retourne les chemins (animalia_parquet, plantae_parquet).
    """
    settings.ensure_dirs()
    zip_path = settings.raw_dir / "backbone.zip"
    tsv_path = settings.raw_dir / "Taxon.tsv"

    _download_backbone(zip_path)
    _extract_taxon_tsv(zip_path, tsv_path)

    col_index = _validate_headers(tsv_path)
    _validate_probes(tsv_path, col_index)

    animalia_records, plantae_records = _stream_and_filter(tsv_path, col_index)

    if sample_size > 0:
        animalia_records = _sample_records(animalia_records, sample_size // 2)
        plantae_records = _sample_records(plantae_records, sample_size // 2)

    animalia_path = settings.bronze_dir / "backbone_animalia.parquet"
    plantae_path = settings.bronze_dir / "backbone_plantae.parquet"

    write_parquet_atomic(_to_arrow_table(animalia_records), animalia_path)
    write_parquet_atomic(_to_arrow_table(plantae_records), plantae_path)

    return animalia_path, plantae_path
