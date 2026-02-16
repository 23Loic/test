"""Suivi de progression du pipeline.

Encapsule tqdm pour afficher des barres de progression avec ETA,
et exporte optionnellement un fichier JSON pour monitoring externe.
"""

import json
import time
from pathlib import Path
from typing import Any

from tqdm import tqdm

from config.settings import settings


class PipelineProgress:
    """Barre de progression enrichie avec stats temps reel et export JSON."""

    def __init__(
        self,
        total: int,
        description: str,
        unit: str = "species",
        export_json: bool = True,
    ):
        self._total = total
        self._description = description
        self._success = 0
        self._failed = 0
        self._skipped = 0
        self._start_time = time.time()
        self._export_json = export_json
        self._json_path = settings.log_dir / "progress.json"

        self._bar = tqdm(
            total=total,
            desc=description,
            unit=unit,
            bar_format=(
                "{l_bar}{bar}| {n_fmt}/{total_fmt} "
                "[{elapsed}<{remaining}, {rate_fmt}] "
                "ok={postfix[ok]} err={postfix[err]} skip={postfix[skip]}"
            ),
            postfix={"ok": 0, "err": 0, "skip": 0},
        )

    def advance(self, success: bool = True, skipped: bool = False) -> None:
        if skipped:
            self._skipped += 1
        elif success:
            self._success += 1
        else:
            self._failed += 1

        self._bar.postfix["ok"] = self._success
        self._bar.postfix["err"] = self._failed
        self._bar.postfix["skip"] = self._skipped
        self._bar.update(1)

        if self._export_json:
            self._write_json()

    def _write_json(self) -> None:
        elapsed = time.time() - self._start_time
        processed = self._success + self._failed + self._skipped
        rate = processed / elapsed if elapsed > 0 else 0
        remaining = (self._total - processed) / rate if rate > 0 else 0

        data = {
            "description": self._description,
            "total": self._total,
            "processed": processed,
            "success": self._success,
            "failed": self._failed,
            "skipped": self._skipped,
            "elapsed_seconds": round(elapsed, 1),
            "eta_seconds": round(remaining, 1),
            "rate_per_second": round(rate, 2),
        }
        try:
            self._json_path.write_text(json.dumps(data, indent=2))
        except OSError:
            pass

    def close(self) -> None:
        self._bar.close()

    def __enter__(self) -> "PipelineProgress":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def print_stats(stats: dict[str, dict[str, int]]) -> None:
    """Affiche les statistiques du pipeline de facon lisible."""
    print("\n--- Pipeline Statistics ---\n")
    for pipeline, counts in sorted(stats.items()):
        total = sum(counts.values())
        print(f"  [{pipeline}] ({total} tasks)")
        for status, count in sorted(counts.items()):
            pct = (count / total * 100) if total > 0 else 0
            print(f"    {status:<20s} {count:>8d}  ({pct:.1f}%)")
    print()
