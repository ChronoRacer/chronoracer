"""Resolve the artifacts bucket from the deployment contract."""

import json
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_CONTRACT = _ROOT / "infra" / "contract" / "names.json"
if not _CONTRACT.is_file():
    _CONTRACT = _ROOT / "names.json"

ARTIFACTS_BUCKET = json.loads(_CONTRACT.read_text(encoding="utf-8"))["artifacts_bucket"]
