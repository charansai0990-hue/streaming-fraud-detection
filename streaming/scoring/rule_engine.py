from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass
class RuleResult:
    score: int = 0
    flags: List[str] = field(default_factory=list)


class RuleEngine:
    def __init__(self) -> None:
        self.threshold = 60

    def score(self, transaction: Dict[str, Any]) -> RuleResult:
        score = 0
        flags: List[str] = []

        if transaction.get("velocity_window_count", 0) > 10:
            score += 40
            flags.append("high_velocity")

        if transaction.get("distance_km", 0) and transaction.get("time_hours", 0):
            speed = transaction["distance_km"] / max(transaction["time_hours"], 1)
            if speed > 900:
                score += 50
                flags.append("geo_impossible_travel")

        bin_number = transaction.get("bin")
        if bin_number and bin_number in {411111, 422222, 444444}:
            score += 60
            flags.append("blacklisted_bin")

        if transaction.get("amount") and transaction.get("zscore_amount", 0) > 5:
            score += 30
            flags.append("unusual_amount")

        if transaction.get("is_new_device") and transaction.get("amount", 0) > 500:
            score += 25
            flags.append("new_device_high_amount")

        return RuleResult(score=score, flags=flags)

    def is_flagged(self, result: RuleResult) -> bool:
        return result.score >= self.threshold
