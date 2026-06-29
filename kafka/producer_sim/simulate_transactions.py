from __future__ import annotations

import argparse
import json
import random
import time
from typing import Any, Dict

try:
    from kafka import KafkaProducer
except ImportError:  # pragma: no cover
    KafkaProducer = None


def build_transaction(customer_id: str, amount: float, fraud: bool = False) -> Dict[str, Any]:
    return {
        "transaction_id": f"txn-{random.randint(1000, 9999)}",
        "customer_id": customer_id,
        "amount": round(amount, 2),
        "currency": "USD",
        "bin": 411111 if fraud else 411111 + random.randint(1, 3),
        "distance_km": 1000 if fraud else 100,
        "time_hours": 1 if fraud else 2,
        "is_new_device": fraud or random.random() < 0.1,
        "timestamp": int(time.time()),
        "velocity_window_count": 12 if fraud else 3,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate fraud transactions into Kafka")
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--fraud-rate", type=float, default=0.02)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--topic", default="transactions.raw")
    args = parser.parse_args()

    if KafkaProducer is None:
        print("kafka-python not installed; printing simulated events instead")
        producer = None
    else:
        producer = KafkaProducer(
            bootstrap_servers=[args.bootstrap_server],
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

    start = time.time()
    while time.time() - start < args.duration:
        for _ in range(args.rate):
            fraud = random.random() < args.fraud_rate
            transaction = build_transaction(customer_id=f"cust-{random.randint(1, 20)}", amount=400 + random.random() * 600, fraud=fraud)
            if producer is None:
                print(json.dumps(transaction))
            else:
                producer.send(args.topic, value=transaction)
        time.sleep(1)

    if producer is not None:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
