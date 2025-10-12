import json, time, random
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092')

while True:
    log = {
        "userId": str(random.randint(1, 1000)),
        "inventory": random.choice(["inv_1", "inv_2", "inv_3"]),
        "adType": random.choice(["click", "impression"]),
        "timestamp": int(time.time() * 1000)
    }
    producer.send('ad_log', json.dumps(log).encode('utf-8'))
    print("Sent:", log)
    time.sleep(0.5)
