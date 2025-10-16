# Simple Kafka JSON producer for sensor data (dev/test)
import json, time, random
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092',
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

topic = "sensor-data"

def gen_sensor():
    return {
        "sensor_id": f"sensor_{random.randint(1,10)}",
        "ts": int(time.time()*1000),
        "value": round(random.uniform(10, 100), 2)
    }

if __name__ == "__main__":
    try:
        while True:
            msg = gen_sensor()
            producer.send(topic, msg)
            print("sent", msg)
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("stopped")
