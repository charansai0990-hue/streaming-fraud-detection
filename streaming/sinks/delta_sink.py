from __future__ import annotations

from typing import Any, Dict, List, Optional

try:
    from pyspark.sql import SparkSession
except ImportError:  # pragma: no cover
    SparkSession = None


class DeltaSink:
    def __init__(self, delta_path: str, spark: Optional[object] = None) -> None:
        self.delta_path = delta_path
        self.spark = spark

    def write(self, rows: List[Dict[str, Any]]) -> None:
        if self.spark is not None and SparkSession is not None:
            df = self.spark.createDataFrame(rows)
            df.write.format("delta").mode("append").save(self.delta_path)
            return

        for row in rows:
            print(f"Writing to Delta at {self.delta_path}: {row}")
