# RabbitMQ 串行消费示例。先启动此脚本创建队列，再运行 examples/send_rabbit.py。
# 把生产脚本的 queue 改为 example_dlx。业务失败后可在 example_dlx.dead 查看原消息。

import json
import os
import time

import pika
from dotenv import load_dotenv
from loguru import logger

# AMQP_URL 由 .env 提供，包含服务地址和登录信息。示例末尾的 %2F 表示默认虚拟主机 /。
load_dotenv()


class Spider:
    # 这个名字标识任务队列。生产者与消费者必须使用同一个队列名。
    queue = "example_dlx"
    # failed 存放被拒绝的消息，exchange 负责把消息路由到该队列。
    failed = "example_dlx.dead"
    exchange = "example_dlx.dlx"

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        # 收到的是解析后的字典，例如 data["url"]。需要标记失败时抛出异常，避免被当成成功确认。
        logger.info("处理任务 {}", data)

    # Pika 收到消息后调用此函数。body 是正文，method.delivery_tag 标识本通道上的这次投递。
    def handle_message(self, ch, method, properties, body):
        try:
            # 把 JSON 字节串解析成字典。解析错误和爬虫错误都走下面的拒绝分支。
            self.process(json.loads(body))
        except Exception:
            logger.exception("任务失败")
            # requeue=False 禁止直接放回原队列。RabbitMQ 会按照配置把它转给死信交换机。
            ch.basic_reject(method.delivery_tag, requeue=False)
        else:
            # 在收到消息的通道上确认这一次投递。确认前连接断开，消息可能再次投递。
            ch.basic_ack(method.delivery_tag)

    def run(self):
        conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
        try:
            # 一个连接可以建立多个通道。这里用同一个通道声明队列、接收消息和确认。
            ch = conn.channel()
            # direct 交换机按路由键精确匹配。先准备好接收死信的目标，再声明任务队列。
            ch.exchange_declare(self.exchange, "direct", durable=True)
            ch.queue_declare(self.failed, durable=True)
            # 这里把死信队列名也用作路由键，与下方 x-dead-letter-routing-key 保持一致。
            ch.queue_bind(self.failed, self.exchange, routing_key=self.failed)
            ch.queue_declare(
                self.queue,
                durable=True,
                arguments={
                    # 这两项告诉 RabbitMQ 消息被拒绝后送往哪里。同名队列重新声明时参数必须一致。
                    "x-dead-letter-exchange": self.exchange,
                    "x-dead-letter-routing-key": self.failed,
                },
            )
            # 上一条确认之后才接收下一条，适合先调通单条消息的业务逻辑。
            ch.basic_qos(prefetch_count=1)
            # 注册回调后由 Pika 分派消息，无需自己循环查询队列。
            ch.basic_consume(self.queue, self.handle_message)
            # 这个循环让主程序保持运行。sleep 的间隔不会限制消息处理速度。
            while ch.is_open:
                time.sleep(1)
        finally:
            conn.close()


if __name__ == "__main__":
    spider = Spider()
    spider.run()
