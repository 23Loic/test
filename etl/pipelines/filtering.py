"""Etape 2 : Filtrage geographique (Europe) et notoriete (Wikipedia).

- Europe : verifie la presence de chaque espece via l'endpoint GBIF occurrence.
- Wikipedia : telecharge le dump des titres d'articles Wikipedia (~300 MB)
  et fait un lookup en memoire O(1) au lieu de milliers d'appels API.
  Cela transforme des heures de requetes en quelques minutes.

Les resultats sont ajoutes comme colonnes booleennes dans les fichiers
Parquet backbone existants, evitant la duplication de donnees.
"""

import asyncio
import gzip
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from config.settings import settings
from etl.core.http_client import (
    DomainConfig,
    HTTPClient,
    PermanentHTTPError,
    TransientHTTPError,
)
from etl.core.io_utils import write_parquet_atomic
from etl.core.progress import PipelineProgress
from etl.core.state_manager import StateManager

logger = structlog.get_logger()


# -- Wikipedia title dump --

def _download_wiki_titles(dest: Path) -> None:
    """Telecharge le dump des titres Wikipedia (gz) si absent."""
    if dest.exists() and dest.stat().st_size > 100_000_000:
        logger.info("wiki_titles_already_downloaded")
        return

    logger.info("wiki_titles_download_start", url=settings.wikipedia_titles_dump_url)
    import urllib.request
    tmp = dest.with_suffix(".tmp")
    try:
        urllib.request.urlretrieve(settings.wikipedia_titles_dump_url, str(tmp))
        os.replace(str(tmp), str(dest))
        logger.info("wiki_titles_download_complete", size=dest.stat().st_size)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def _load_wiki_titles(gz_path: Path) -> set[str]:
    """Charge les titres Wikipedia en memoire (~1-2 GB RAM, ~20M titres).

    Les titres sont normalises : underscores remplaces par des espaces,
    premiere lettre en majuscule (convention MediaWiki).
    """
    logger.info("wiki_titles_loading")
    titles: set[str] = set()
    with gzip.open(gz_path, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            title = line.strip().replace("_", " ")
            if title:
                titles.add(title)
    logger.info("wiki_titles_loaded", count=len(titles))
    return titles


def _check_wikipedia_existence(
    canonical_names: list[str], wiki_titles: set[str]
) -> dict[str, bool]:
    """Verifie l'existence d'une page Wikipedia pour chaque nom canonique.

    Le lookup est O(1) par nom grace au set en memoire.
    Convention MediaWiki : premiere lettre majuscule, espaces.
    """
    results = {}
    for name in canonical_names:
        normalized = name.strip().replace("_", " ")
        if normalized:
            normalized = normalized[0].upper() + normalized[1:]
        results[name] = normalized in wiki_titles
    return results


# -- Europe filtering via GBIF occurrence API --

async def _check_europe_batch(
    client: HTTPClient,
    state: StateManager,
    species_keys: list[str],
    pipeline_name: str,
    progress: PipelineProgress,
) -> dict[str, bool]:
    """Verifie la presence en Europe pour un lot d'especes via GBIF occurrence API.

    Utilise le state manager pour l'idempotence : les especes deja verifiees
    avec succes sont skipees. pipeline_name distingue animalia/plantae.
    """
    results: dict[str, bool] = {}

    async def check_one(species_key: str) -> None:
        if not state.claim_task(pipeline_name, species_key):
            progress.advance(skipped=True)
            return

        url = f"{settings.gbif_api_base}/occurrence/search"
        params = {"taxonKey": species_key, "continent": "EUROPE", "limit": "1"}

        try:
            data = await client.get_json(url, params=params)
            has_occurrence = isinstance(data, dict) and data.get("count", 0) > 0
            results[species_key] = has_occurrence
            state.complete_task(pipeline_name, species_key)
            progress.advance(success=True)
        except PermanentHTTPError as e:
            results[species_key] = False
            state.fail_task(pipeline_name, species_key, str(e), permanent=True)
            progress.advance(success=False)
        except (TransientHTTPError, Exception) as e:
            results[species_key] = False
            state.fail_task(pipeline_name, species_key, str(e), permanent=False)
            progress.advance(success=False)

    tasks = [check_one(k) for k in species_keys]
    await asyncio.gather(*tasks)
    return results


async def _run_europe_filtering(
    parquet_path: Path,
    state: StateManager,
    run_id: str,
    sample_size: int = 0,
) -> None:
    """Filtre un fichier backbone Parquet par presence en Europe.

    Ajoute une colonne 'is_europe' au fichier Parquet existant.
    Utilise un nom de pipeline distinct par fichier pour eviter les collisions.
    """
    table = pq.read_table(parquet_path)
    taxon_ids = table.column("taxon_id").to_pylist()
    keys = [str(k) for k in taxon_ids]

    # Nom de pipeline distinct par fichier source
    kingdom_tag = parquet_path.stem.replace("backbone_", "")
    pipeline_name = f"europe_filter_{kingdom_tag}"

    if sample_size > 0:
        keys = keys[:sample_size]

    state.register_tasks(pipeline_name, keys, run_id)
    pending = state.get_pending_tasks(pipeline_name)

    if not pending:
        logger.info("europe_filter_already_complete", file=str(parquet_path))
        return

    logger.info("europe_filter_start", total=len(pending), file=str(parquet_path))

    domain_configs = {
        "api.gbif.org": DomainConfig(
            rate_per_second=settings.gbif_rate_limit,
            max_concurrent=settings.gbif_max_concurrent,
            timeout=settings.gbif_timeout,
        ),
    }
    user_agent = f"BiodiversityETL/1.0 ({settings.wikipedia_contact_email})"

    europe_map: dict[str, bool] = {}

    async with HTTPClient(domain_configs, user_agent) as client:
        with PipelineProgress(len(pending), f"Europe filter ({kingdom_tag})") as progress:
            for i in range(0, len(pending), settings.batch_size):
                batch = pending[i : i + settings.batch_size]
                batch_results = await _check_europe_batch(
                    client, state, batch, pipeline_name, progress
                )
                europe_map.update(batch_results)

    # Ajouter la colonne is_europe au Parquet existant
    europe_flags = [
        europe_map.get(str(tid), False) for tid in taxon_ids
    ]
    table = table.append_column("is_europe", pa.array(europe_flags, type=pa.bool_()))
    write_parquet_atomic(table, parquet_path)
    logger.info(
        "europe_filter_complete",
        total=len(taxon_ids),
        in_europe=sum(europe_flags),
    )


def _add_wikipedia_flags(parquet_path: Path, wiki_titles: set[str]) -> None:
    """Ajoute une colonne 'has_wikipedia' au fichier Parquet backbone."""
    table = pq.read_table(parquet_path)
    names = table.column("canonical_name").to_pylist()
    wiki_map = _check_wikipedia_existence(names, wiki_titles)
    flags = [wiki_map.get(n, False) for n in names]
    table = table.append_column("has_wikipedia", pa.array(flags, type=pa.bool_()))
    write_parquet_atomic(table, parquet_path)
    logger.info(
        "wikipedia_flags_added",
        total=len(names),
        with_wikipedia=sum(flags),
        file=str(parquet_path),
    )


async def run_filtering(
    state: StateManager, run_id: str, sample_size: int = 0
) -> None:
    """Point d'entree du filtrage.

    1. Telecharge le dump Wikipedia et verifie l'existence des pages (Plantae)
    2. Filtre par presence en Europe (Animalia + Plantae)
    """
    animalia_path = settings.bronze_dir / "backbone_animalia.parquet"
    plantae_path = settings.bronze_dir / "backbone_plantae.parquet"

    if not animalia_path.exists() or not plantae_path.exists():
        raise FileNotFoundError(
            "Backbone Parquet files not found. Run backbone ingestion first."
        )

    # Wikipedia existence check pour Plantae (via title dump, pas l'API)
    wiki_dump_path = settings.raw_dir / "enwiki-titles.gz"
    _download_wiki_titles(wiki_dump_path)
    wiki_titles = _load_wiki_titles(wiki_dump_path)
    _add_wikipedia_flags(plantae_path, wiki_titles)
    _add_wikipedia_flags(animalia_path, wiki_titles)
    del wiki_titles  # Liberer ~1-2 GB de RAM

    # Europe filtering via GBIF API
    await _run_europe_filtering(animalia_path, state, run_id, sample_size)
    await _run_europe_filtering(plantae_path, state, run_id, sample_size)
