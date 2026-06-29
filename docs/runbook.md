# Runbook

1. Create and activate a Python virtual environment.
2. Install dependencies with `pip install -r requirements.txt`.
3. Start Kafka with `docker compose up -d`.
4. Run the simulator with `python kafka/producer_sim/simulate_transactions.py --rate 100 --fraud-rate 0.02 --duration 30`.
5. Start the streaming scaffold with `python streaming/main_stream.py`.
