from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def write_json(path: Path, payload: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Supprimer un fichier existant avant d'écrire plutôt que de le tronquer :
    # sur un volume partagé entre conteneurs (ex. scraper CLI vs tâche Airflow),
    # deux UID différents peuvent produire ce fichier ; unlink ne demande que le
    # droit d'écriture sur le dossier, pas sur le fichier existant.
    path.unlink(missing_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def output_path(out_dir: Path, source: str, logical_date: str, filename: str = "jobs.json") -> Path:
    return out_dir / f"source={source}" / f"dt={logical_date}" / filename
