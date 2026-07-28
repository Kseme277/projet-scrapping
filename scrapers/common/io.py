from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def write_json(path: Path, payload: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def output_path(out_dir: Path, source: str, logical_date: str, filename: str = "jobs.json") -> Path:
    return out_dir / f"source={source}" / f"dt={logical_date}" / filename
