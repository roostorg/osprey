from typing import Any

import pytest
import requests
from osprey.engine.executor.execution_context import ExpectedUdfException, ExternalServiceException
from udfs import open_model


class _FakeResponse:
    def __init__(self, status_code: int, body: Any, text: str = '') -> None:
        self.status_code = status_code
        self._body = body
        self.text = text

    def json(self) -> Any:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


@pytest.fixture(autouse=True)
def _pigeon_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(open_model, '_base_url', lambda: 'http://pigeon.test')
    monkeypatch.setattr(open_model, '_token', lambda: 'dev-token')
    monkeypatch.setattr(open_model, '_timeout_seconds', lambda: 2.5)


def _capture_post(monkeypatch: pytest.MonkeyPatch, response: Any) -> dict[str, Any]:
    captured: dict[str, Any] = {}

    def fake_post(url: str, **kwargs: Any) -> Any:
        captured['url'] = url
        captured.update(kwargs)
        if isinstance(response, Exception):
            raise response
        return response

    monkeypatch.setattr(open_model._session, 'post', fake_post)
    return captured


def test_pre_bound_policy_sends_no_policy_and_returns_score(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_post(monkeypatch, _FakeResponse(200, {'results': [{'label': 'verdict', 'score': 0.91}]}))

    score = open_model.classify(text='rate me', model='rate-me')

    assert score == pytest.approx(0.91)
    assert captured['url'] == 'http://pigeon.test/v1/classify'
    assert captured['json'] == {'model': 'rate-me', 'input': {'text': 'rate me'}}
    assert captured['headers'] == {'Authorization': 'Bearer dev-token'}
    assert captured['timeout'] == 2.5


def test_runtime_policy_includes_policy_text(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_post(monkeypatch, _FakeResponse(200, {'results': [{'label': 'verdict', 'score': 0.4}]}))

    score = open_model.classify(text='hi', model='shieldstral', policy='Flag harassment.')

    assert score == pytest.approx(0.4)
    assert captured['json'] == {
        'model': 'shieldstral',
        'input': {'text': 'hi'},
        'policy': 'Flag harassment.',
    }


def test_media_url_is_sent_in_input(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_post(monkeypatch, _FakeResponse(200, {'results': [{'label': 'verdict', 'score': 0.7}]}))

    score = open_model.classify(
        text='', model='shieldstral', policy='Flag violent imagery.', media_url='https://cdn.test/a.jpg'
    )

    assert score == pytest.approx(0.7)
    assert captured['json'] == {
        'model': 'shieldstral',
        'input': {'text': '', 'mediaUrl': 'https://cdn.test/a.jpg'},
        'policy': 'Flag violent imagery.',
    }


@pytest.mark.parametrize('error', [requests.ConnectTimeout(), requests.ConnectionError()])
def test_transport_error_is_skipped_quietly(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    _capture_post(monkeypatch, error)

    with pytest.raises(ExpectedUdfException):
        open_model.classify(text='hi', model='rate-me')


def test_non_200_raises_external_service_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    _capture_post(monkeypatch, _FakeResponse(404, None, text='unknown model'))

    with pytest.raises(ExternalServiceException):
        open_model.classify(text='hi', model='does-not-exist')


@pytest.mark.parametrize(
    'body',
    [
        {'results': []},
        {'results': [{'label': 'verdict'}]},
        {},
        ValueError('not json'),
    ],
)
def test_unreadable_body_raises_external_service_exception(monkeypatch: pytest.MonkeyPatch, body: Any) -> None:
    _capture_post(monkeypatch, _FakeResponse(200, body, text='garbage'))

    with pytest.raises(ExternalServiceException):
        open_model.classify(text='hi', model='rate-me')
