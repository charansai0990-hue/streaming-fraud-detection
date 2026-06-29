from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Any


def train_model(output_path: str = "ml/artifacts/model.json") -> Dict[str, Any]:
    artifact = {
        "model_name": "fraud-xgboost",
        "version": 1,
        "threshold": 0.7,
        "description": "Placeholder model artifact for local development",
    }
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(artifact, indent=2))
    return artifact


if __name__ == "__main__":
    print(train_model())
