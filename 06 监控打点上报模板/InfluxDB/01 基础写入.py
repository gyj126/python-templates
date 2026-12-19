# 写入一个心跳数据点，再查出最近的记录。运行后应看到 alive 的值为 1。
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
    # 行协议用空格分隔三部分：表名和标签、字段、时间戳。alive=1i 中的 i 指明整数。
    write([f"heartbeat,spider=demo alive=1i {time.time_ns()}"])
    # 按时间倒序取最新记录。库里有旧数据时也能只查看最近写入的点。
    print(query("SELECT * FROM heartbeat ORDER BY time DESC LIMIT 1"))


if __name__ == "__main__":
    main()
