from unittest.mock import Mock

import pytest
from conftest import load, paths


@pytest.mark.parametrize("path", [p for n in range(1, 7) for p in paths(n)])
def test_import(path):
    load(path)


def test_extension_missing(monkeypatch):
    monkeypatch.delenv("PLAYWRIGHT_MCP_EXTENSION_TOKEN", raising=False)
    with pytest.raises(KeyError, match="TOKEN"):
        load(paths(1)[2]).main()


def test_failed_publish_keeps_offset(monkeypatch):
    module = load(
        next(p for p in paths(4) if p.parent.name == "同步" and p.name.startswith("03"))
    )
    consumer, producer = Mock(), Mock()
    monkeypatch.setattr(module, "Consumer", lambda _: consumer)
    monkeypatch.setattr(module, "Producer", lambda _: producer)
    msg = Mock()
    msg.value.return_value = b"bad"
    msg.error.return_value = None
    consumer.poll.return_value = msg
    producer.flush.side_effect = RuntimeError("未确认")
    with pytest.raises(RuntimeError, match="未确认"):
        module.Spider().run()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()
