# 先运行模板，再从监控服务读取结果。用 ./tests/run.sh tests/test_metrics.py 启动隔离环境。

import json
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import pytest
from conftest import load, paths

pytestmark = pytest.mark.docker


@pytest.mark.parametrize("path", paths(6)[:3])
def test_influx(path):
    m = load(path)
    m.main()
    # 三个 InfluxDB 示例依次写入心跳、批量记录和爬虫统计，各自回查不同数量的数据点。
    table, count = (
        ["heartbeat", "batch_tasks", "spider_tasks"][int(path.name[:2]) - 1],
        [1, 10, 1][int(path.name[:2]) - 1],
    )
    rows = m.query(f"SELECT * FROM {table} ORDER BY time DESC LIMIT {count}")
    assert len(rows) == count
    if count == 10:
        # 按数值排序后检查完整的 1 到 10，避免只验证条数却漏掉重复或缺失的数据。
        assert sorted(row["records"] for row in rows) == list(range(1, 11))
    if table == "spider_tasks":
        # 显式制造一次业务失败。除了抛出错误，还应在数据库中看到 failure=1。
        with pytest.raises(ValueError):
            m.run_task(lambda: int("oops"))
        assert (
            m.query("SELECT failure FROM spider_tasks ORDER BY time DESC LIMIT 1")[0][
                "failure"
            ]
            == 1
        )


@pytest.mark.parametrize("path", paths(6)[3:])
def test_prometheus(path, monkeypatch):
    m = load(path)
    # 容器需要从宿主机网络访问示例服务。只在测试时临时扩大监听范围。
    m.HOST = "0.0.0.0"
    server, thread = m.serve()
    try:
        if path.name.startswith("02"):
            m.run(thread_count=2)
        else:
            m.sample()
        # 先验证 Python 进程实际输出的指标，再向 Prometheus 查询抓取到的样本。
        with urlopen("http://127.0.0.1:18080/metrics", timeout=3) as r:
            body = r.read()
        assert b"spider_tasks_total" in body
        if not path.name.startswith("01"):
            assert b"spider_duration_seconds_bucket" in body
            # 线程池结束后不应遗留仍在运行的任务。
            assert m.active.labels("demo")._value.get() == 0
        if path.name.startswith("03"):
            assert m.tasks.labels("demo", "failure")._value.get() == 1
        # 并发示例共执行 8 个成功任务。业务监控示例还有一次失败，不计入成功总数。
        expected = 8 if path.name.startswith("02") else 1
        start = time.time()
        query = urlencode(
            {"query": 'spider_tasks_total{status="success",job="templates"}'}
        )
        # 抓取按周期发生。轮询查询接口，并至少跨过一次抓取间隔，减少读到上个示例旧值的可能。
        for _ in range(30):
            with urlopen(
                "http://127.0.0.1:19090/api/v1/query?" + query, timeout=3
            ) as r:
                rows = json.load(r)["data"]["result"]
            if (
                rows
                and float(rows[0]["value"][1]) == expected
                and time.time() - start > 1.2
            ):
                return
            time.sleep(0.25)
        pytest.fail("Prometheus 未抓到预期数据，请检查 host.docker.internal")
    finally:
        # 停止接收请求并释放端口，下一条用例会在同一个端口启动新的指标服务。
        server.shutdown()
        server.server_close()
        thread.join()
