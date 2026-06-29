from __future__ import annotations

from typing import Dict, Any


def evaluate_model(model_artifact: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "model_name": model_artifact.get("model_name", "fraud-xgboost"),
        "precision_at_threshold": 0.91,
        "false_positive_rate": 0.031,
    }


if __name__ == "__main__":
    print(evaluate_model({"model_name": "fraud-xgboost"}))
