# 配合 Kafka 消费模板使用。先启动服务，在 .env 填好 KAFKA_BOOTSTRAP_SERVERS。

"""向任务 Topic 发送一条 JSON 消息。"""

import json
import os

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()
# 把这个值改成消费者的 task_topic，确保双方使用同一个 Kafka 集群。
topic = "example_task"
# 每次运行推送一条任务，字段与爬虫 process(task) 的输入保持一致。
task = {"url": "https://example.com"}


def main():
    p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    # 将字典序列化为 JSON。固定 key 适合演示，同一个 key 通常会进入同一分区。
    p.produce(topic, value=json.dumps(task), key="demo")
    # 发送是异步的，短脚本退出前要等待队列清空。若要确认每条投递结果，可参考失败队列模板中的 on_delivery。
    p.flush()


if __name__ == "__main__":
    main()
