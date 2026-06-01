from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import pandas as pd
import json
import time

# Configurations
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
SPEED_FACTOR = 1000
LOG_INTERVAL = 100
COLS = ["trans_num", "unix_time", "cc_num", "merchant", "category", "amt", "is_fraud"]

def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers = BOOTSTRAP_SERVERS,
        value_serializer = lambda v: json.dumps(v).encode("utf-8"),
        key_serializer = lambda k: k.encode("utf-8"),
    )

def load_transactions(file_path: str, cols: list, sort_col: str) -> pd.DataFrame:
    return (
        pd.read_csv(file_path)[cols]
        .sort_values(sort_col)
        .reset_index(drop=True)
    )

def stream_transactions(producer: KafkaProducer, df: pd.DataFrame):
    prev_unix = None
    for i, row in df.iterrows():
        if prev_unix is not None:
            delay = (row["unix_time"] - prev_unix) / SPEED_FACTOR
            time.sleep(max(0, delay)) 
        
        try:
            producer.send(
                topic=TOPIC,
                key=row["trans_num"],
                value=row.to_dict()
            )
        except Exception as e:
            print(f"[ERROR] Failed to send record {i}: {e}")

        if i % LOG_INTERVAL == 0:
            print(f"Sent {i} records | latest amt: {row['amt']} | fraud: {row['is_fraud']}")

        prev_unix = row["unix_time"]

    producer.flush()
    print("Done....")

def ensure_topic_exists(topic: str, num_partitions: int, replication_factor: int = 1):
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        admin.create_topics([
            NewTopic(name=topic, num_partitions=num_partitions, replication_factor=replication_factor)
        ])
        print(f"[INFO] Topic '{topic}' created.")
    except TopicAlreadyExistsError:
        print(f"[INFO] Topic '{topic}' already exists.")
    finally:
        admin.close()

if __name__ == '__main__':
    ensure_topic_exists(topic=TOPIC, num_partitions=3)
    df = load_transactions(file_path="./data/fraudTrain.csv", cols=COLS, sort_col="unix_time")
    producer = make_producer()
    stream_transactions(producer=producer, df=df)
