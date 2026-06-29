from __future__ import annotations

from typing import Any, Dict, List


class RedshiftSink:
    def __init__(self, table_name: str = "flagged_transactions") -> None:
        self.table_name = table_name

    def sync(self, rows: List[Dict[str, Any]]) -> None:
        for row in rows:
            print(f"Syncing to Redshift table {self.table_name}: {row}")
