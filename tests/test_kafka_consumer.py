"""Проверки фиксации смещений после сохранения показаний через API."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from src.streaming.consumer import consume, process_message


def message():
    return SimpleNamespace(
        topic=lambda: 'sensor-readings', partition=lambda: 1, offset=lambda: 7,
        key=lambda: b'demo:3', error=lambda: None,
        value=lambda: b'{"session_id":"demo","engine_id":3,"cycle":1}',
    )


def test_commits_only_after_api_reply():
    event = message()
    consumer = Mock()
    consumer.commit.return_value = [SimpleNamespace(error=None)]

    def respond(request):
        assert request.url.params['require_persistence'] == 'true'
        consumer.commit.assert_not_called()
        result = json.loads(request.content)
        result.update(status='insufficient_history', risk=None, warning=None)
        return httpx.Response(200, json=result)

    with httpx.Client(base_url='http://api', transport=httpx.MockTransport(respond)) as client:
        assert process_message(consumer, client, event)['status'] == 'insufficient_history'
    consumer.commit.assert_called_once_with(message=event, asynchronous=False)


@pytest.mark.parametrize('status', [409, 422, 503])
def test_api_failure_leaves_offset_uncommitted(status):
    consumer = Mock()
    with httpx.Client(base_url='http://api', transport=httpx.MockTransport(
        lambda request: httpx.Response(status)
    )) as client:
        with pytest.raises(RuntimeError, match=r'sensor-readings\[1\]@7'):
            process_message(consumer, client, message())
    consumer.commit.assert_not_called()


def test_consume_counts_only_committed_messages():
    first = message()
    second = message()
    second.offset = lambda: 8
    second.value = lambda: b'{"session_id":"demo","engine_id":3,"cycle":30}'
    consumer = Mock()
    consumer.poll.side_effect = [None, first, second]
    consumer.commit.return_value = [SimpleNamespace(error=None)]

    def respond(request):
        result = json.loads(request.content)
        if result['cycle'] == 30:
            result.update(status='ok', risk=0.9, warning=True)
        else:
            result.update(status='insufficient_history', risk=None, warning=None)
        return httpx.Response(200, json=result)

    with httpx.Client(base_url='http://api', transport=httpx.MockTransport(respond)) as client:
        counts = consume(consumer, client, 'sensor-readings', max_messages=2)

    consumer.subscribe.assert_called_once_with(['sensor-readings'])
    assert [call.kwargs['message'] for call in consumer.commit.call_args_list] == [first, second]
    assert counts == {'committed': 2, 'predictions': 1, 'insufficient_history': 1, 'warnings': 1}
