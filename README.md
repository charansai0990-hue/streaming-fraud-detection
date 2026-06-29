# Streaming Fraud Detection Platform

A real-time transaction scoring pipeline that consumes events from Apache Kafka, applies rule-based and ML-assisted fraud scoring, writes flagged transactions to Delta Lake, and syncs to AWS Redshift for analytics and case management.

## Repository Layout

```text
streaming-fraud-detection/
├── kafka/
│   ├── producer_sim/
│   │   └── simulate_transactions.py
│   └── schema/
│       └── transaction_event.json
├── streaming/
│   ├── main_stream.py
│   ├── scoring/
│   │   ├── rule_engine.py
│   │   ├── ml_scorer.py
│   │   └── feature_builder.py
│   └── sinks/
│       ├── delta_sink.py
│       └── redshift_sink.py
├── ml/
│   ├── train_model.py
│   ├── evaluate_model.py
│   └── mlflow_register.py
├── airflow/
│   └── dags/
│       ├── backfill_dag.py
│       └── model_retrain_dag.py
├── monitoring/
│   ├── grafana_dashboard.json
│   └── alert_rules.yml
├── infra/
│   └── terraform/
│       └── main.tf
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   ├── fraud_rules.md
│   └── runbook.md
├── docker-compose.yml
├── requirements.txt
└── .gitignore
```

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python kafka/producer_sim/simulate_transactions.py --rate 100 --fraud-rate 0.02 --duration 30
```

## Local end-to-end demo

```bash
bash scripts/run_local_end_to_end.sh
```

This starts Kafka via Docker Compose, creates the `transactions.raw` topic, runs the streaming job against Kafka, and writes scored transactions to `/tmp/fraud_delta`.

To stop the stack afterwards:

```bash
bash scripts/stop_local_stack.sh
```

## Notes

This repository is a scaffold aligned to the design described in the original README, with runnable Python modules and tests for rule-based fraud detection.
