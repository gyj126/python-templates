# 批量写入 10 个数据点并回查最近 10 条。观察返回结果中 records 与时间的对应关系。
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


def main():
    now = time.time_ns()
    # 把 n 加到起始时间上，让同一组标签的 10 个数据点拥有不同时间戳。records 是整数字段。
    lines = [f"batch_tasks,spider=demo records={n}i {now + n}" for n in range(1, 11)]
    # 这里 start 依次为 0、5。切片右端不包含在内，所以每次发送 5 条。
    for start in range(0, len(lines), 5):
        write(lines[start : start + 5])
    # 按时间倒序取最新记录。库里有旧数据时也能只查看最近写入的点。
    print(query("SELECT * FROM batch_tasks ORDER BY time DESC LIMIT 10"))


if __name__ == "__main__":
    main()
