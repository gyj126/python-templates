# 分别模拟一次成功和一次解析失败。到 /metrics 查看按 status 区分的两组任务数。
# 程序启动后会保持运行，等待 Prometheus 定期抓取。按 Ctrl+C 停止。

import time
from threading import Event

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)

# 默认仅供本机访问。如需让 Docker 中的 Prometheus 抓取，按 README 调整监听地址。
HOST = "127.0.0.1"
# 注册表收集本脚本的指标。下方 HTTP 服务必须使用同一个注册表才能展示这些数据。
registry = CollectorRegistry()
# Counter 记录累计次数。每组标签值对应一条时间序列，适合使用爬虫名和有限种结果状态。
tasks = Counter("spider_tasks", "处理任务数", ["spider", "status"], registry=registry)

# Gauge 表示此刻仍在运行的任务数。任务结束后这个值会下降，全部完成时应为 0。
active = Gauge("spider_active", "正在处理的任务数", ["spider"], registry=registry)
# Histogram 把任务耗时按秒计入不同区间，同时记录总耗时和次数。
duration = Histogram(
    "spider_duration_seconds", "任务耗时", ["spider"], registry=registry
)


def run_task(task):
    # 进入时并发数加 1 并开始计时，退出时并发数减 1。任务抛异常时也会执行清理。
    with active.labels("demo").track_inprogress(), duration.labels("demo").time():
        try:
            # 传入函数本身，确保计时覆盖实际执行过程。
            result = task()
        except Exception:
            tasks.labels("demo", "failure").inc()
            # 先累计失败次数，再把原始异常交还给调用者，方便上层决定如何处理。
            raise
        # 标签值顺序对应 spider 和 status。inc() 默认将该组计数加 1。
        tasks.labels("demo", "success").inc()
        return result


def serve():
    # 启动后台 HTTP 服务。可以先直接访问 /metrics 验证，再检查 Prometheus 查询结果。
    return start_http_server(18080, addr=HOST, registry=registry)


def sample():
    run_task(lambda: time.sleep(0.05))
    try:
        # 故意触发 ValueError，验证失败也会计数。实际接入时替换为自己的业务函数。
        run_task(lambda: int("invalid"))
    except ValueError:
        print("已记录一次模拟的解析失败")


if __name__ == "__main__":
    serve()
    sample()
    # 让主线程等待，给 Prometheus 留出抓取时间。程序退出后内存中的累计值会重置。
    Event().wait()
