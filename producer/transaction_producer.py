import json
import random
import time
import uuid
from datetime import datetime

from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

MERCHANTS = ["grocery", "electronics", "travel", "restaurant", "online", "atm"]
LOCATIONS = ["Cape Town", "Johannesburg", "Durban", "Pretoria", "London", "New York"]


def generate_transaction():
    return {
        "transaction_id": str(uuid.uuid4()),
        "card_id": f"card_{random.randint(1, 500)}",
        "amount": round(random.uniform(10, 10000), 2),
        "merchant_category": random.choice(MERCHANTS),
        "location": random.choice(LOCATIONS),
        "timestamp": datetime.utcnow().isoformat(),
    }


if __name__ == "__main__":
    while True:
        tx = generate_transaction()
        producer.produce(
            "bank_transactions",
            key=tx["card_id"],
            value=json.dumps(tx),
        )
        producer.flush()
        print(f"Sent: {tx}")
        time.sleep(0.5)