from streaming.pyspark_pipeline import score_transaction
from streaming.scoring.feature_builder import FeatureBuilder
from streaming.scoring.ml_scorer import MLScorer
from streaming.scoring.rule_engine import RuleEngine


def test_score_transaction_adds_enrichment_fields():
    tx = {
        "customer_id": "cust-001",
        "timestamp": 1710000000,
        "amount": 800,
        "bin": 411111,
        "distance_km": 1000,
        "time_hours": 1,
        "is_new_device": True,
        "velocity_window_count": 12,
    }
    result = score_transaction(tx, FeatureBuilder(), RuleEngine(), MLScorer())
    assert result["is_flagged"] is True
    assert "rule_score" in result
    assert "ml_score" in result
