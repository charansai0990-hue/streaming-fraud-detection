from streaming.main_stream import process_transaction
from streaming.scoring.feature_builder import FeatureBuilder
from streaming.scoring.ml_scorer import MLScorer
from streaming.scoring.rule_engine import RuleEngine
from streaming.sinks.delta_sink import DeltaSink
from streaming.sinks.redshift_sink import RedshiftSink


def test_process_transaction_returns_flagged_result():
    transaction = {
        "customer_id": "cust-001",
        "timestamp": 1710000000,
        "amount": 800,
        "bin": 411111,
        "distance_km": 1000,
        "time_hours": 1,
        "is_new_device": True,
        "velocity_window_count": 12,
    }
    result = process_transaction(
        transaction,
        FeatureBuilder(),
        RuleEngine(),
        MLScorer(),
        DeltaSink("/tmp/fraud_delta"),
        RedshiftSink(),
    )
    assert result["is_flagged"] is True
