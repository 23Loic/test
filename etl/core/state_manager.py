"""Gestionnaire d'etat base sur SQLite.

Assure l'idempotence du pipeline : chaque tache (appel API, traitement)
est tracee avec un statut persistant. Permet l'arret/reprise sans perte
ni doublon. Introduit un concept de run_id pour distinguer les executions
successives (utile si le backbone GBIF change de version).
"""

import sqlite3
import time
import uuid
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import Iterator

import structlog

logger = structlog.get_logger()


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    SUCCESS = "SUCCESS"
    FAILED_PERMANENT = "FAILED_PERMANENT"  # 404, 400 -- ne sera jamais retente
    FAILED_RETRY = "FAILED_RETRY"          # 5xx, 429 -- retentable


class StateManager:
    """Gestionnaire d'etat persistant pour le pipeline.

    Chaque tache est identifiee par (pipeline, task_key) ou pipeline est
    le nom de l'etape (ex: 'gbif_enrichment') et task_key l'identifiant
    unique de la tache (ex: le species_key).
    """

    def __init__(self, db_path: Path):
        self._db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self._db_path), timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    run_id      TEXT PRIMARY KEY,
                    started_at  REAL NOT NULL,
                    finished_at REAL,
                    status      TEXT NOT NULL DEFAULT 'RUNNING'
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    pipeline    TEXT NOT NULL,
                    task_key    TEXT NOT NULL,
                    run_id      TEXT NOT NULL,
                    status      TEXT NOT NULL DEFAULT 'PENDING',
                    attempts    INTEGER NOT NULL DEFAULT 0,
                    last_error  TEXT,
                    created_at  REAL NOT NULL,
                    updated_at  REAL NOT NULL,
                    PRIMARY KEY (pipeline, task_key)
                );

                CREATE INDEX IF NOT EXISTS idx_tasks_status
                    ON tasks (pipeline, status);
            """)

    # -- Gestion des runs --

    def start_run(self) -> str:
        """Demarre un nouveau run et retourne son identifiant."""
        run_id = uuid.uuid4().hex[:12]
        now = time.time()
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO runs (run_id, started_at, status) VALUES (?, ?, 'RUNNING')",
                (run_id, now),
            )
        logger.info("run_started", run_id=run_id)
        return run_id

    def get_latest_run_id(self) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT run_id FROM runs ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
        return row["run_id"] if row else None

    def finish_run(self, run_id: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE runs SET finished_at = ?, status = 'FINISHED' WHERE run_id = ?",
                (time.time(), run_id),
            )

    # -- Gestion des taches --

    def register_tasks(
        self, pipeline: str, task_keys: list[str], run_id: str
    ) -> int:
        """Enregistre un lot de taches. Ignore celles deja presentes (idempotent).

        Retourne le nombre de nouvelles taches inserees.
        """
        now = time.time()
        inserted = 0
        with self._connect() as conn:
            for key in task_keys:
                try:
                    conn.execute(
                        """INSERT INTO tasks (pipeline, task_key, run_id, status, created_at, updated_at)
                           VALUES (?, ?, ?, 'PENDING', ?, ?)""",
                        (pipeline, key, run_id, now, now),
                    )
                    inserted += 1
                except sqlite3.IntegrityError:
                    pass  # Tache deja enregistree
        return inserted

    def get_pending_tasks(self, pipeline: str, limit: int = 0) -> list[str]:
        """Retourne les task_keys en attente ou en echec retentable."""
        query = """
            SELECT task_key FROM tasks
            WHERE pipeline = ? AND status IN ('PENDING', 'FAILED_RETRY')
            ORDER BY RANDOM()
        """
        if limit > 0:
            query += f" LIMIT {limit}"
        with self._connect() as conn:
            rows = conn.execute(query, (pipeline,)).fetchall()
        return [r["task_key"] for r in rows]

    def claim_task(self, pipeline: str, task_key: str) -> bool:
        """Marque une tache comme IN_PROGRESS (protection crash).

        Retourne False si la tache n'est plus disponible (concurrence).
        """
        with self._connect() as conn:
            cursor = conn.execute(
                """UPDATE tasks SET status = 'IN_PROGRESS', updated_at = ?
                   WHERE pipeline = ? AND task_key = ?
                   AND status IN ('PENDING', 'FAILED_RETRY')""",
                (time.time(), pipeline, task_key),
            )
        return cursor.rowcount > 0

    def complete_task(self, pipeline: str, task_key: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """UPDATE tasks SET status = 'SUCCESS', updated_at = ?
                   WHERE pipeline = ? AND task_key = ?""",
                (time.time(), pipeline, task_key),
            )

    def fail_task(
        self, pipeline: str, task_key: str, error: str, permanent: bool = False
    ) -> None:
        status = TaskStatus.FAILED_PERMANENT if permanent else TaskStatus.FAILED_RETRY
        with self._connect() as conn:
            conn.execute(
                """UPDATE tasks
                   SET status = ?, last_error = ?, attempts = attempts + 1, updated_at = ?
                   WHERE pipeline = ? AND task_key = ?""",
                (status.value, error, time.time(), pipeline, task_key),
            )

    def get_stats(self, pipeline: str | None = None) -> dict[str, dict[str, int]]:
        """Retourne les statistiques par pipeline et par statut."""
        with self._connect() as conn:
            if pipeline:
                rows = conn.execute(
                    "SELECT pipeline, status, COUNT(*) as cnt FROM tasks WHERE pipeline = ? GROUP BY pipeline, status",
                    (pipeline,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT pipeline, status, COUNT(*) as cnt FROM tasks GROUP BY pipeline, status"
                ).fetchall()

        stats: dict[str, dict[str, int]] = {}
        for row in rows:
            p = row["pipeline"]
            if p not in stats:
                stats[p] = {}
            stats[p][row["status"]] = row["cnt"]
        return stats

    def reset(self, pipeline: str | None = None) -> int:
        """Supprime toutes les taches (ou celles d'un pipeline). Retourne le nombre supprime."""
        with self._connect() as conn:
            if pipeline:
                cursor = conn.execute("DELETE FROM tasks WHERE pipeline = ?", (pipeline,))
            else:
                cursor = conn.execute("DELETE FROM tasks")
                conn.execute("DELETE FROM runs")
        logger.info("state_reset", pipeline=pipeline or "ALL", deleted=cursor.rowcount)
        return cursor.rowcount

    def recover_stale_tasks(self, max_age_seconds: int = 3600) -> int:
        """Remet en PENDING les taches IN_PROGRESS depuis trop longtemps (crash recovery)."""
        cutoff = time.time() - max_age_seconds
        with self._connect() as conn:
            cursor = conn.execute(
                """UPDATE tasks SET status = 'PENDING', updated_at = ?
                   WHERE status = 'IN_PROGRESS' AND updated_at < ?""",
                (time.time(), cutoff),
            )
        if cursor.rowcount > 0:
            logger.info("stale_tasks_recovered", count=cursor.rowcount)
        return cursor.rowcount
