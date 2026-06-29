from __future__ import annotations

from typing import Any, Dict


def register_model(model_artifact: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "registered_model": model_artifact.get("model_name", "fraud-xgboost"),
        "version": model_artifact.get("version", 1),
        "status": "registered",
    }


if __name__ == "__main__":
    print(register_model({"model_name": "fraud-xgboost", "version": 1}))
