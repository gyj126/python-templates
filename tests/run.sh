#!/bin/sh
# 从仓库任意位置启动，退出时只清理本次创建的 Compose 项目。
set -eu
cd "$(dirname "$0")/.."
uv sync --locked
export COMPOSE_PROJECT_NAME="templates-test-$$"
compose() { docker compose --env-file /dev/null -f compose.yaml -p "$COMPOSE_PROJECT_NAME" "$@"; }
trap 'compose down -v' EXIT
trap 'exit 130' INT TERM
compose up -d
for attempt in $(seq 1 60); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18181/health)" = 401 ] &&
       curl -fsS http://127.0.0.1:19090/-/ready >/dev/null 2>&1 &&
       compose exec -T rabbit rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1 &&
       compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:19092 --list >/dev/null 2>&1; then
        break
    fi
    if [ "$attempt" = 60 ]; then compose ps; exit 1; fi
    sleep 1
done
INFLUX_TOKEN=$(compose exec -T influx influxdb3 create token --admin --format json | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["token"])')
export INFLUX_TOKEN
.venv/bin/pytest -q "$@"
