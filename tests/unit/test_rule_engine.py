from streaming.scoring.rule_engine import RuleEngine


def test_flagged_transaction_scores_highly():
    engine = RuleEngine()
    result = engine.score(
        {
            "velocity_window_count": 12,
            "distance_km": 1000,
            "time_hours": 1,
            "bin": 411111,
            "amount": 800,
            "zscore_amount": 6,
            "is_new_device": True,
        }
    )
    assert result.score >= 60
    assert engine.is_flagged(result) is True


def test_clean_transaction_is_not_flagged():
    engine = RuleEngine()
    result = engine.score({"velocity_window_count": 3, "amount": 100, "zscore_amount": 0, "is_new_device": False})
    assert result.score == 0
    assert engine.is_flagged(result) is False
