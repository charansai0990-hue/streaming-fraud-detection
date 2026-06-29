from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streaming.scoring.feature_builder import FeatureBuilder
from streaming.scoring.ml_scorer import MLScorer
from streaming.scoring.rule_engine import RuleEngine
from streaming.sinks.delta_sink import DeltaSink
from streaming.sinks.redshift_sink import RedshiftSink

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
except ImportError:  # pragma: no cover
    SparkSession = None
    F = None


def score_transaction(transaction: Dict[str, Any], feature_builder: FeatureBuilder, rule_engine: RuleEngine, ml_scorer: MLScorer) -> Dict[str, Any]:
    features = feature_builder.compute_features(transaction)
    enriched = {**transaction, **features}
    rule_result = rule_engine.score(enriched)
    ml_score = ml_scorer.predict_proba(features)
    enriched["rule_score"] = rule_result.score
    enriched["ml_score"] = ml_score
    enriched["is_flagged"] = rule_engine.is_flagged(rule_result) or ml_score > 0.7
    return enriched


def build_spark_session(app_name: str = "fraud-detection-stream") -> Optional[object]:
    if SparkSession is None:
        return None
    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.3.2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def process_spark_batch(batch_df, batch_id: int, args, spark: Optional[object] = None) -> None:
    if F is None:
        return

    feature_builder = FeatureBuilder()
    rule_engine = RuleEngine()
    ml_scorer = MLScorer()
    delta_sink = DeltaSink(args.delta_path, spark=spark)
    redshift_sink = RedshiftSink(args.redshift_table)

    rows = batch_df.collect()
    transactions: List[Dict[str, Any]] = []
    for row in rows:
        payload = row["value"] if "value" in row.asDict() else row["payload"]
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        if not payload:
            continue
        try:
            transaction = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if not isinstance(transaction, dict):
            continue
        transaction["batch_id"] = batch_id
        transactions.append(transaction)

    if not transactions:
        return

    enriched_rows = [score_transaction(transaction, feature_builder, rule_engine, ml_scorer) for transaction in transactions]
    delta_sink.write(enriched_rows)
    redshift_sink.sync(enriched_rows)


def run_streaming_job(args, spark: Optional[object] = None) -> None:
    if SparkSession is None or F is None:
        print("PySpark not available; falling back to a single-sample run")
        return

    spark = spark or build_spark_session()
    if spark is None:
        print("Unable to create Spark session")
        return

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .load()
    )

    parsed = kafka_df.selectExpr("CAST(value AS STRING) AS payload")
    query = (
        parsed.writeStream.foreachBatch(
            lambda batch_df, batch_id: process_spark_batch(batch_df, batch_id, args, spark=spark)
        )
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_path)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )

    query.awaitTermination()
