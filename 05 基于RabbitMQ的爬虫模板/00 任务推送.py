# 运行前在 .env 设置 AMQP_URL。用消费者日志核对收到的 URL。

"""先启动消费者创建队列，生产者只检查已有队列。"""

import json
import os

import pika
from dotenv import load_dotenv

load_dotenv()
# 默认对应无死信版。测试死信版时改成 example_dlx，并先启动对应消费者。
queue = "example_plain"
# 每次运行推送一条任务，字段与爬虫 process(task) 的输入保持一致。
task = {"url": "https://example.com"}


def main():
    conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
    try:
        ch = conn.channel()
        # passive=True 只检查队列是否存在，队列不存在会报错。这样不会用错误参数创建同名队列。
        ch.queue_declare(queue, passive=True)
        # 空字符串表示默认交换机，第二个参数是路由键。默认交换机按队列名路由。
        ch.basic_publish(
            "",
            queue,
            json.dumps(task).encode(),
            # delivery_mode=2 请求持久化消息，配合消费者声明的持久化队列使用。
            properties=pika.BasicProperties(delivery_mode=2),
        )
    finally:
        # 即使队列检查失败，也要释放连接。
        conn.close()


if __name__ == "__main__":
    main()
