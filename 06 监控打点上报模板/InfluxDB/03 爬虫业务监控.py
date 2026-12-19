# 把爬虫函数传给 run_task，记录执行结果和耗时，再按结果和速度分组统计。
# 先启动 InfluxDB 3，在本地 .env 填写 INFLUX_URL 和 INFLUX_TOKEN。令牌创建步骤见 README。

import json
import os
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from dotenv import load_dotenv

load_dotenv()
# 修改数据库名时，确保当前令牌对这个库有读写权限。
DATABASE = "templates"


# 写入和查询共用同一个 HTTP 入口。body 是字节串时默认发 POST，为 None 时默认发 GET。
def request(path, params, body=None):
    host = os.environ["INFLUX_URL"].rstrip("/")
    # 把库名放到查询参数中。urlencode 会处理 SQL 中的空格和特殊字符。
    params["db"] = DATABASE
    req = Request(
        host + "/api/v3/" + path + "?" + urlencode(params),
        data=body,
        headers={
            # 令牌放在请求头里。排查连接问题时不要把完整请求头写入日志。
            "Authorization": "Bearer " + os.environ["INFLUX_TOKEN"],
            "Content-Type": "text/plain",
        },
    )
    # 在连接关闭之前读完响应。地址错误、连接超时或服务返回错误状态时可能抛出异常。
    with urlopen(req, timeout=10) as response:
        return response.read()


def write(lines):
    # 每行一个点，同一组标签使用不同的纳秒时间戳
    # 用换行符拼接多条行协议数据，编码成 UTF-8 后一次发送。时间精度要与 time_ns() 一致。
    request("write_lp", {"precision": "nanosecond"}, ("\n".join(lines)).encode())


def query(sql):
    # 指定服务端返回 JSON，再把响应字节转换成可以遍历的 Python 对象。
    return json.loads(request("query_sql", {"q": sql, "format": "json"}))


def run_task(task, active=1):
    """用实际任务替换 task，active 表示采样时正在运行的任务数。"""
    # 用单调计时器计算耗时，用 time_ns() 记录数据点对应的实际时间。
    start = time.perf_counter()
    ok = False
    try:
        # 传入的是可调用对象，执行到这里才真正开始工作。异常会跳过 ok = True。
        result = task()
        ok = True
        return result
    finally:
        # 即使上面 return 或抛出异常，finally 也会执行，因此成功、失败都能记录。
        elapsed = time.perf_counter() - start
        status = "success" if ok else "failure"
        # 把耗时分成两档，方便 SQL 分组。不要把每个 URL 或任务 ID 都用作标签。
        bucket = "fast" if elapsed < 1 else "slow"
        # 每次任务贡献 total=1。成功与失败两个整数字段只有一个为 1，可以直接求和。
        line = f"spider_tasks,spider=demo,status={status},bucket={bucket} total=1i,success={int(ok)}i,failure={int(not ok)}i,active={active}i,seconds={elapsed} {time.time_ns()}"
        try:
            # 单独处理写入错误，避免监控故障覆盖爬虫的返回值或原始异常。
            write([line])
        except Exception as exc:
            print(f"监控上报失败: {exc}")


def main():
    # 用短暂休眠模拟一次成功任务。接入时可写 run_task(fetch)，传入函数本身。
    run_task(lambda: time.sleep(0.05))
    print(
        # 按 status 和 bucket 的组合分组，每组对 total 求和得到任务数量。
        query(
            "SELECT status,bucket,sum(total) AS tasks FROM spider_tasks GROUP BY status,bucket"
        )
    )


if __name__ == "__main__":
    main()
