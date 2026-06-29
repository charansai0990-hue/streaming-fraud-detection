from __future__ import annotations

from typing import Any, Dict


class MLScorer:
    def __init__(self, model_name: str = "fraud-xgboost") -> None:
        self.model_name = model_name

    def predict_proba(self, features: Dict[str, Any]) -> float:
        # Placeholder heuristic that stays deterministic for local development.
        risk_signal = sum(float(features.get(key, 0)) for key in ("velocity_window_count_60s", "velocity_window_count_300s"))
        return min(1.0, risk_signal / 100.0)
