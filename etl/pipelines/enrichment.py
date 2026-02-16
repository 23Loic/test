"""Etape 3 : Enrichissement des especes filtrees.

Recupere les donnees brutes depuis trois sources :
- GBIF Species API : noms vernaculaires, descriptions, medias, distributions, profils
- Wikipedia : texte complet de l'article, categories
- AVONET : donnees morphologiques des oiseaux (masse, envergure, type de vol)

Toutes les donnees sont stockees BRUTES, sans transformation ni extraction.
"""

import asyncio
import json
import os
import time
from pathlib import Path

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


# -- Schemas de sortie --

GBIF_ENRICHED_SCHEMA = pa.schema([
    ("species_key", pa.int64()),
    ("scientific_name", pa.utf8()),
    ("vernacular_names", pa.utf8()),     # JSON brut
    ("descriptions", pa.utf8()),         # JSON brut
    ("media", pa.utf8()),                # JSON brut
    ("distributions", pa.utf8()),        # JSON brut
    ("species_profiles", pa.utf8()),     # JSON brut
    ("iucn_red_list_category", pa.utf8()),
    ("fetched_at", pa.float64()),
    ("gbif_api_version", pa.utf8()),
])

WIKIPEDIA_SCHEMA = pa.schema([
    ("species_key", pa.int64()),
    ("scientific_name", pa.utf8()),
    ("wikipedia_page_id", pa.int64()),
    ("wikipedia_title", pa.utf8()),
    ("wikipedia_url", pa.utf8()),
    ("wikipedia_content", pa.utf8()),    # Texte complet brut
    ("extract_text", pa.utf8()),         # Premier paragraphe
    ("categories", pa.utf8()),           # JSON liste
    ("fetched_at", pa.float64()),
])


# -- GBIF Enrichment --

async def _enrich_one_gbif(
    client: HTTPClient,
    species_key: int,
    scientific_name: str,
) -> dict:
    """Recupere toutes les metadonnees GBIF pour une espece."""
    base = f"{settings.gbif_api_base}/species/{species_key}"
    now = time.time()

    # Appel principal pour les infos de base (dont IUCN)
    main_data = await client.get_json(base) or {}
    iucn = main_data.get("iucnRedListCategory", "")

    # Sous-endpoints en parallele
    endpoints = {
        "vernacular_names": f"{base}/vernacularNames",
        "descriptions": f"{base}/descriptions",
        "media": f"{base}/media",
        "distributions": f"{base}/distributions",
        "species_profiles": f"{base}/speciesProfiles",
    }

    sub_results = {}
    tasks = []

    async def fetch_sub(name: str, url: str) -> None:
        try:
            data = await client.get_json(url)
            sub_results[name] = json.dumps(data, ensure_ascii=False)
        except PermanentHTTPError:
            sub_results[name] = "{}"
        except TransientHTTPError:
            sub_results[name] = "{}"

    for name, url in endpoints.items():
        tasks.append(fetch_sub(name, url))
    await asyncio.gather(*tasks)

    return {
        "species_key": species_key,
        "scientific_name": scientific_name,
        "vernacular_names": sub_results.get("vernacular_names", "{}"),
        "descriptions": sub_results.get("descriptions", "{}"),
        "media": sub_results.get("media", "{}"),
        "distributions": sub_results.get("distributions", "{}"),
        "species_profiles": sub_results.get("species_profiles", "{}"),
        "iucn_red_list_category": iucn,
        "fetched_at": now,
        "gbif_api_version": "v1",
    }


async def _run_gbif_enrichment(
    species_list: list[tuple[int, str]],
    state: StateManager,
    run_id: str,
    client: HTTPClient,
) -> list[dict]:
    """Enrichit un lot d'especes via GBIF API avec tracking idempotent."""
    keys = [str(k) for k, _ in species_list]
    state.register_tasks("gbif_enrichment", keys, run_id)
    pending = state.get_pending_tasks("gbif_enrichment")

    if not pending:
        logger.info("gbif_enrichment_already_complete")
        return []

    pending_set = set(pending)
    to_process = [(k, n) for k, n in species_list if str(k) in pending_set]
    results: list[dict] = []

    logger.info("gbif_enrichment_start", total=len(to_process))

    with PipelineProgress(len(to_process), "GBIF enrichment") as progress:
        for i in range(0, len(to_process), settings.batch_size):
            batch = to_process[i : i + settings.batch_size]
            batch_tasks = []

            for species_key, sci_name in batch:
                sk = str(species_key)
                if not state.claim_task("gbif_enrichment", sk):
                    progress.advance(skipped=True)
                    continue

                async def process(key: int = species_key, name: str = sci_name, sk: str = sk) -> None:
                    try:
                        record = await _enrich_one_gbif(client, key, name)
                        results.append(record)
                        state.complete_task("gbif_enrichment", sk)
                        progress.advance(success=True)
                    except PermanentHTTPError as e:
                        state.fail_task("gbif_enrichment", sk, str(e), permanent=True)
                        progress.advance(success=False)
                    except Exception as e:
                        state.fail_task("gbif_enrichment", sk, str(e), permanent=False)
                        progress.advance(success=False)

                batch_tasks.append(process())

            if batch_tasks:
                await asyncio.gather(*batch_tasks)

    return results


# -- Wikipedia Enrichment --

async def _enrich_one_wikipedia(
    client: HTTPClient,
    species_key: int,
    scientific_name: str,
) -> dict | None:
    """Recupere le contenu Wikipedia complet pour une espece."""
    base_url = settings.wikipedia_api_url
    now = time.time()

    # Recherche de la page par titre (nom scientifique)
    search_params = {
        "action": "query",
        "titles": scientific_name,
        "prop": "extracts|categories|info",
        "explaintext": "1",
        "exsectionformat": "plain",
        "inprop": "url",
        "cllimit": "50",
        "format": "json",
        "redirects": "1",
    }

    data = await client.get_json(base_url, params=search_params)
    if not data:
        return None

    pages = data.get("query", {}).get("pages", {})
    if not pages:
        return None

    # L'API retourne {page_id: {...}} ; -1 signifie page non trouvee
    page_id, page_data = next(iter(pages.items()))
    if page_id == "-1" or "missing" in page_data:
        return None

    content = page_data.get("extract", "")
    if not content:
        return None

    categories = [
        cat.get("title", "").replace("Category:", "")
        for cat in page_data.get("categories", [])
    ]

    # Premier paragraphe = tout le texte avant le premier double saut de ligne
    first_para = content.split("\n\n")[0] if content else ""

    return {
        "species_key": species_key,
        "scientific_name": scientific_name,
        "wikipedia_page_id": int(page_id),
        "wikipedia_title": page_data.get("title", ""),
        "wikipedia_url": page_data.get("fullurl", ""),
        "wikipedia_content": content,
        "extract_text": first_para,
        "categories": json.dumps(categories, ensure_ascii=False),
        "fetched_at": now,
    }


async def _run_wikipedia_enrichment(
    species_list: list[tuple[int, str]],
    state: StateManager,
    run_id: str,
    client: HTTPClient,
) -> list[dict]:
    """Enrichit un lot d'especes via Wikipedia API avec tracking idempotent."""
    keys = [str(k) for k, _ in species_list]
    state.register_tasks("wiki_enrichment", keys, run_id)
    pending = state.get_pending_tasks("wiki_enrichment")

    if not pending:
        logger.info("wiki_enrichment_already_complete")
        return []

    pending_set = set(pending)
    to_process = [(k, n) for k, n in species_list if str(k) in pending_set]
    results: list[dict] = []

    logger.info("wiki_enrichment_start", total=len(to_process))

    with PipelineProgress(len(to_process), "Wikipedia enrichment") as progress:
        # Traitement sequentiel en petits lots (rate limit 1 req/s)
        for species_key, sci_name in to_process:
            sk = str(species_key)
            if not state.claim_task("wiki_enrichment", sk):
                progress.advance(skipped=True)
                continue

            try:
                record = await _enrich_one_wikipedia(client, species_key, sci_name)
                if record:
                    results.append(record)
                    state.complete_task("wiki_enrichment", sk)
                    progress.advance(success=True)
                else:
                    state.fail_task("wiki_enrichment", sk, "no_page", permanent=True)
                    progress.advance(success=False)
            except PermanentHTTPError as e:
                state.fail_task("wiki_enrichment", sk, str(e), permanent=True)
                progress.advance(success=False)
            except Exception as e:
                state.fail_task("wiki_enrichment", sk, str(e), permanent=False)
                progress.advance(success=False)

    return results


# -- AVONET (donnees morphologiques oiseaux) --

def _download_avonet(dest: Path) -> None:
    """Telecharge le dataset AVONET (fichier Excel) si absent."""
    if dest.exists() and dest.stat().st_size > 1_000_000:
        logger.info("avonet_already_downloaded")
        return

    logger.info("avonet_download_start")
    import urllib.request
    tmp = dest.with_suffix(".tmp")
    try:
        urllib.request.urlretrieve(settings.avonet_url, str(tmp))
        os.replace(str(tmp), str(dest))
        logger.info("avonet_download_complete", size=dest.stat().st_size)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def _ingest_avonet() -> None:
    """Ingere le dataset AVONET en Parquet brut.

    AVONET fournit masse corporelle, envergure, type de vol pour ~11K especes
    d'oiseaux. Ces donnees seront essentielles pour le scoring de risque
    aviaire en couche Silver.
    """
    dest_xlsx = settings.raw_dir / "avonet.xlsx"
    output_path = settings.bronze_dir / "avonet_raw.parquet"

    if output_path.exists():
        logger.info("avonet_parquet_already_exists")
        return

    _download_avonet(dest_xlsx)

    try:
        import duckdb
        con = duckdb.connect()
        # DuckDB peut lire directement les fichiers Excel
        con.execute("INSTALL spatial; LOAD spatial;")
        table = con.execute(
            f"SELECT * FROM st_read('{dest_xlsx}')"
        ).arrow()
        con.close()
    except Exception:
        # Fallback : utiliser openpyxl si DuckDB ne gere pas le format
        logger.warning("avonet_duckdb_failed_trying_openpyxl")
        try:
            import pandas as pd
            df = pd.read_excel(dest_xlsx, engine="openpyxl")
            table = pa.Table.from_pandas(df)
        except ImportError:
            logger.error(
                "avonet_ingestion_failed",
                reason="Neither duckdb spatial nor openpyxl available",
            )
            return

    write_parquet_atomic(table, output_path)
    logger.info("avonet_ingestion_complete", rows=table.num_rows)


# -- Orchestration --

def _load_species_to_enrich() -> list[tuple[int, str]]:
    """Charge la liste des especes a enrichir depuis les fichiers backbone.

    Ne prend que les especes presentes en Europe (is_europe=True).
    Pour les Plantae, ne prend que celles avec une page Wikipedia.
    """
    species: list[tuple[int, str]] = []

    animalia_path = settings.bronze_dir / "backbone_animalia.parquet"
    plantae_path = settings.bronze_dir / "backbone_plantae.parquet"

    for path, extra_filter in [
        (animalia_path, "is_europe = true"),
        (plantae_path, "is_europe = true AND has_wikipedia = true"),
    ]:
        if not path.exists():
            continue

        import duckdb
        con = duckdb.connect()
        table = pq.read_table(path)
        con.register("taxa", table)

        # Verifier que les colonnes de filtre existent
        columns = [f.name for f in table.schema]
        if "is_europe" not in columns:
            logger.warning("column_missing", file=str(path), column="is_europe")
            # Pas de filtre Europe, prendre tout
            query = "SELECT DISTINCT taxon_id, scientific_name FROM taxa WHERE taxonomic_status = 'accepted'"
        else:
            query = f"SELECT DISTINCT taxon_id, scientific_name FROM taxa WHERE taxonomic_status = 'accepted' AND {extra_filter}"

        rows = con.execute(query).fetchall()
        species.extend([(int(r[0]), r[1]) for r in rows])
        con.close()

    logger.info("species_to_enrich_loaded", count=len(species))
    return species


async def run_enrichment(
    state: StateManager, run_id: str, sample_size: int = 0
) -> None:
    """Point d'entree de l'enrichissement.

    1. Ingere AVONET (synchrone, fichier statique)
    2. Charge la liste des especes a enrichir
    3. Lance l'enrichissement GBIF (async, haute concurrence)
    4. Lance l'enrichissement Wikipedia (async, faible concurrence)
    5. Ecrit les fichiers Parquet de sortie
    """
    _ingest_avonet()

    species_list = _load_species_to_enrich()
    if sample_size > 0:
        species_list = species_list[:sample_size]

    if not species_list:
        logger.warning("no_species_to_enrich")
        return

    domain_configs = {
        "api.gbif.org": DomainConfig(
            rate_per_second=settings.gbif_rate_limit,
            max_concurrent=settings.gbif_max_concurrent,
            timeout=settings.gbif_timeout,
        ),
        "en.wikipedia.org": DomainConfig(
            rate_per_second=settings.wikipedia_rate_limit,
            max_concurrent=settings.wikipedia_max_concurrent,
            timeout=settings.wikipedia_timeout,
        ),
    }
    user_agent = (
        f"BiodiversityETL/1.0 ({settings.wikipedia_contact_email}) "
        f"Python/aiohttp"
    )

    async with HTTPClient(domain_configs, user_agent) as client:
        # GBIF enrichment (haute concurrence, ~10 req/s)
        gbif_records = await _run_gbif_enrichment(
            species_list, state, run_id, client
        )
        if gbif_records:
            gbif_table = pa.Table.from_pylist(gbif_records, schema=GBIF_ENRICHED_SCHEMA)
            write_parquet_atomic(
                gbif_table, settings.bronze_dir / "enriched_gbif.parquet"
            )

        # Wikipedia enrichment (faible concurrence, 1 req/s)
        wiki_ids = _load_wikipedia_species_ids()
        wiki_species = [
            (k, n) for k, n in species_list
            if k in wiki_ids
        ]
        logger.info("wiki_enrichment_filtered", total=len(wiki_species))

        wiki_records = await _run_wikipedia_enrichment(
            wiki_species, state, run_id, client
        )
        if wiki_records:
            wiki_table = pa.Table.from_pylist(wiki_records, schema=WIKIPEDIA_SCHEMA)
            write_parquet_atomic(
                wiki_table, settings.bronze_dir / "enriched_wikipedia.parquet"
            )


def _load_wikipedia_species_ids() -> set[int]:
    """Charge l'ensemble des taxon_ids ayant le flag has_wikipedia=True.

    Fait un seul scan par fichier backbone au lieu d'un lookup par espece.
    """
    import duckdb

    ids: set[int] = set()
    for filename in ["backbone_animalia.parquet", "backbone_plantae.parquet"]:
        path = settings.bronze_dir / filename
        if not path.exists():
            continue
        try:
            table = pq.read_table(path)
            cols = [f.name for f in table.schema]
            if "has_wikipedia" not in cols:
                continue
            con = duckdb.connect()
            con.register("taxa", table)
            rows = con.execute(
                "SELECT taxon_id FROM taxa WHERE has_wikipedia = true"
            ).fetchall()
            ids.update(int(r[0]) for r in rows)
            con.close()
        except Exception:
            continue
    return ids
