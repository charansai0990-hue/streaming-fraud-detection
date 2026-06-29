from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any, Dict

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streaming.pyspark_pipeline import build_spark_session, run_streaming_job, score_transaction
from streaming.scoring.feature_builder import FeatureBuilder
from streaming.scoring.ml_scorer import MLScorer
from streaming.scoring.rule_engine import RuleEngine
from streaming.sinks.delta_sink import DeltaSink
from streaming.sinks.redshift_sink import RedshiftSink


def process_transaction(transaction: Dict[str, Any], feature_builder: FeatureBuilder, rule_engine: RuleEngine, ml_scorer: MLScorer, delta_sink: DeltaSink, redshift_sink: RedshiftSink) -> Dict[str, Any]:
    return score_transaction(transaction, feature_builder, rule_engine, ml_scorer)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the fraud detection streaming job")
    parser.add_argument("--kafka-bootstrap", default="localhost:9092")
    parser.add_argument("--delta-path", default="/tmp/fraud_delta")
    parser.add_argument("--checkpoint-path", default="/tmp/fraud_checkpoint")
    parser.add_argument("--topic", default="transactions.raw")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--redshift-table", default="flagged_transactions")
    parser.add_argument("--sample-only", action="store_true", help="Process a single synthetic transaction instead of starting a Spark stream")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    feature_builder = FeatureBuilder()
    rule_engine = RuleEngine()
    ml_scorer = MLScorer()
    delta_sink = DeltaSink(args.delta_path)
    redshift_sink = RedshiftSink(args.redshift_table)

    if args.sample_only:
        sample_transaction = {
            "customer_id": "cust-001",
            "timestamp": 1710000000,
            "amount": 800,
            "bin": 411111,
            "distance_km": 1000,
            "time_hours": 1,
            "is_new_device": True,
            "velocity_window_count": 12,
        }

        result = process_transaction(sample_transaction, feature_builder, rule_engine, ml_scorer, delta_sink, redshift_sink)
        delta_sink.write([result])
        redshift_sink.sync([result])
        print(f"Processed transaction: {result}")
        return

    spark = build_spark_session()
    if spark is None:
        sample_transaction = {
            "customer_id": "cust-001",
            "timestamp": 1710000000,
            "amount": 800,
            "bin": 411111,
            "distance_km": 1000,
            "time_hours": 1,
            "is_new_device": True,
            "velocity_window_count": 12,
        }
        result = process_transaction(sample_transaction, feature_builder, rule_engine, ml_scorer, delta_sink, redshift_sink)
        delta_sink.write([result])
        redshift_sink.sync([result])
        print(f"Processed transaction: {result}")
    else:
        run_streaming_job(args, spark=spark)


if __name__ == "__main__":
    main()
