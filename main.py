"""Orchestrateur principal du pipeline Bronze.

Usage:
    python main.py                 # Execution complete
    python main.py --sample 1000   # Mode test (1000 especes max)
    python main.py --resume        # Reprendre apres interruption
    python main.py --stats         # Afficher les statistiques
    python main.py --reset         # Reinitialiser l'etat
    python main.py --step backbone # Executer une seule etape
"""

import argparse
import asyncio
import sys
import time

import structlog

from config.settings import settings
from etl.core.progress import print_stats
from etl.core.state_manager import StateManager


def _configure_logging() -> None:
    """Configure structlog pour des logs lisibles en console et JSON en fichier."""
    settings.ensure_dirs()

    import logging

    log_level = getattr(logging, settings.log_level.upper(), logging.INFO)

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pipeline Bronze - Biodiversite Aeroportuaire"
    )
    parser.add_argument(
        "--sample", type=int, default=0,
        help="Limiter le traitement a N especes (mode test)",
    )
    parser.add_argument(
        "--resume", action="store_true",
        help="Reprendre le dernier run interrompu",
    )
    parser.add_argument(
        "--stats", action="store_true",
        help="Afficher les statistiques du pipeline",
    )
    parser.add_argument(
        "--reset", action="store_true",
        help="Reinitialiser l'etat du pipeline",
    )
    parser.add_argument(
        "--step",
        choices=["backbone", "filtering", "enrichment"],
        default=None,
        help="Executer une seule etape du pipeline",
    )
    return parser.parse_args()


async def _run_pipeline(
    state: StateManager,
    run_id: str,
    sample_size: int = 0,
    step: str | None = None,
) -> None:
    """Execute les trois etapes du pipeline Bronze dans l'ordre."""
    logger = structlog.get_logger()
    start = time.time()

    steps = ["backbone", "filtering", "enrichment"]
    if step:
        steps = [step]

    for s in steps:
        step_start = time.time()
        logger.info("step_start", step=s)

        if s == "backbone":
            from etl.pipelines.backbone_ingestion import run_backbone_ingestion
            run_backbone_ingestion(sample_size=sample_size)

        elif s == "filtering":
            from etl.pipelines.filtering import run_filtering
            await run_filtering(state, run_id, sample_size=sample_size)

        elif s == "enrichment":
            from etl.pipelines.enrichment import run_enrichment
            await run_enrichment(state, run_id, sample_size=sample_size)

        elapsed = time.time() - step_start
        logger.info("step_complete", step=s, elapsed_seconds=round(elapsed, 1))

    total = time.time() - start
    logger.info("pipeline_complete", total_seconds=round(total, 1))


def main() -> None:
    args = _parse_args()
    _configure_logging()
    logger = structlog.get_logger()

    settings.ensure_dirs()
    state = StateManager(settings.state_db_path)

    # Recuperer les taches IN_PROGRESS bloquees (crash precedent)
    state.recover_stale_tasks()

    if args.stats:
        stats = state.get_stats()
        if stats:
            print_stats(stats)
        else:
            print("No pipeline data found.")
        return

    if args.reset:
        deleted = state.reset()
        print(f"State reset: {deleted} tasks deleted.")
        return

    # Determiner le run_id
    if args.resume:
        run_id = state.get_latest_run_id()
        if not run_id:
            logger.error("no_previous_run_found")
            sys.exit(1)
        logger.info("resuming_run", run_id=run_id)
    else:
        run_id = state.start_run()

    sample_size = args.sample or settings.sample_size

    try:
        asyncio.run(
            _run_pipeline(state, run_id, sample_size=sample_size, step=args.step)
        )
        state.finish_run(run_id)
    except KeyboardInterrupt:
        logger.warning("pipeline_interrupted")
        print("\nPipeline interrupted. Use --resume to continue.")
        sys.exit(130)
    except Exception as e:
        logger.exception("pipeline_failed", error=str(e))
        sys.exit(1)

    # Afficher les stats finales
    stats = state.get_stats()
    if stats:
        print_stats(stats)


if __name__ == "__main__":
    main()
