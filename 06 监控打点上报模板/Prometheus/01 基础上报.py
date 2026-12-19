# 演示一次成功计数。打开 http://127.0.0.1:18080/metrics 搜索 spider_tasks_total。
# 程序启动后会保持运行，等待 Prometheus 定期抓取。按 Ctrl+C 停止。

from threading import Event

from prometheus_client import (
    CollectorRegistry,
    Counter,
    start_http_server,
)

# 默认仅供本机访问。如需让 Docker 中的 Prometheus 抓取，按 README 调整监听地址。
HOST = "127.0.0.1"
# 注册表收集本脚本的指标。下方 HTTP 服务必须使用同一个注册表才能展示这些数据。
registry = CollectorRegistry()
# Counter 记录累计次数。每组标签值对应一条时间序列，适合使用爬虫名和有限种结果状态。
tasks = Counter("spider_tasks", "处理任务数", ["spider", "status"], registry=registry)


def serve():
    # 启动后台 HTTP 服务。可以先直接访问 /metrics 验证，再检查 Prometheus 查询结果。
    return start_http_server(18080, addr=HOST, registry=registry)


def sample():
    # 标签值顺序对应 spider 和 status。inc() 默认将该组计数加 1。
    tasks.labels("demo", "success").inc()


if __name__ == "__main__":
    serve()
    sample()
    # 让主线程等待，给 Prometheus 留出抓取时间。程序退出后内存中的累计值会重置。
    Event().wait()
