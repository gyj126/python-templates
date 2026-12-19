"""先启动消费者创建队列，生产者只检查已有队列。"""

import json
import os

import pika
from dotenv import load_dotenv

load_dotenv()
queue = "example_plain"


def main():
    conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
    try:
        ch = conn.channel()
        ch.queue_declare(queue, passive=True)
        ch.basic_publish(
            "",
            queue,
            json.dumps({"url": "https://example.com"}).encode(),
            properties=pika.BasicProperties(delivery_mode=2),
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
