"""向任务 Topic 发送一条 JSON 消息。"""

import json
import os

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()
topic = "example_task"


def main():
    p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    p.produce(topic, value=json.dumps({"url": "https://example.com"}), key="demo")
    p.flush()


if __name__ == "__main__":
    main()
