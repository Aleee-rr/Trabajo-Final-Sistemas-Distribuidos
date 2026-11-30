"""Regenera contratos/openapi.json a partir de contratos/openapi.yaml (fuente de verdad).

Uso: python scripts/generar_openapi_json.py
Requiere PyYAML (pip install pyyaml).
"""
import json
from pathlib import Path

import yaml

CONTRATOS = Path(__file__).resolve().parents[1] / "contratos"

documento = yaml.safe_load((CONTRATOS / "openapi.yaml").read_text(encoding="utf-8"))
(CONTRATOS / "openapi.json").write_text(
    json.dumps(documento, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
)
print("contratos/openapi.json regenerado")
