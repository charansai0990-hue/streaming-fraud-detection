from __future__ import annotations

from collections import defaultdict, deque
from time import time
from typing import Any, Deque, Dict, List, Optional


class FeatureBuilder:
    def __init__(self, window_sizes_seconds: Optional[List[int]] = None) -> None:
        self.window_sizes_seconds = window_sizes_seconds or [60, 300, 3600]
        self.customer_windows: Dict[str, Dict[int, Deque[Dict[str, Any]]]] = defaultdict(lambda: {size: deque() for size in self.window_sizes_seconds})

    def compute_features(self, transaction: Dict[str, Any]) -> Dict[str, Any]:
        customer_id = transaction.get("customer_id")
        timestamp = transaction.get("timestamp", time())
        features: Dict[str, Any] = {}

        if customer_id is None:
            return features

        windows = self.customer_windows[customer_id]
        for size in self.window_sizes_seconds:
            bucket = windows[size]
            cutoff = timestamp - size
            while bucket and bucket[0]["timestamp"] < cutoff:
                bucket.popleft()
            bucket.append(transaction)
            features[f"velocity_window_count_{size}s"] = len(bucket)

        return features
