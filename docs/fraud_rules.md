# Fraud Rules

- High velocity: more than 10 transactions in a short window.
- Geo impossible travel: distance/time ratio exceeds 900 km/h.
- Blacklisted BIN: card bin is known to be compromised.
- Unusual amount: amount is more than 5 standard deviations from the customer's historical average.
- New device + high amount: first-seen device and amount greater than $500.
