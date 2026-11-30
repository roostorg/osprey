"""UDF that scores content against a Pigeon-served open-model policy.

Pigeon is ROOST's open-model classifier gateway; it exposes ``POST /v1/classify``
and returns a ``verdict`` score in [0, 1]. This UDF issues one HTTP call per
``(content, policy)`` and returns that score, so SML rules can threshold on it.

Named ``open_model`` to stay clear of the unrelated internal ``pigeon`` gRPC
framework under ``osprey_worker/.../lib/pigeon`` (health/metrics plumbing): same
word, different thing.

Both of Pigeon's call shapes are supported through the optional ``policy`` arg:

- Pre-bound policy signal (``model`` names a policy already seeded in Pigeon)::

    ClassifyWithOpenModel(text=PostText, model='rate-me')
    # -> POST {"model": "rate-me", "input": {"text": ...}}

- Runtime policy (``model`` names a policy-steerable base, policy text supplied
  per call; the path Pigeon's own tests call "the Osprey path")::

    ClassifyWithOpenModel(text=PostText, model='shieldstral', policy='Flag harassment.')
    # -> POST {"model": "shieldstral", "input": {"text": ...}, "policy": "Flag harassment."}

Configuration is read from the Osprey config (env-backed):

- ``PIGEON_URL`` (default ``http://localhost:8900``)
- ``PIGEON_TOKEN`` (default ``dev-token``)
- ``PIGEON_TIMEOUT_SECONDS`` (default ``10.0``)

Osprey evaluates rules synchronously, so each call sits in the per-event latency
budget: ``execute_async`` is set so the engine runs the HTTP call off the critical
path, and the timeout bounds the worst case.
"""

from __future__ import annotations

import requests
from osprey.engine.executor.execution_context import (
    ExecutionContext,
    ExpectedUdfException,
    ExternalServiceException,
)
from osprey.engine.udf.arguments import ArgumentsBase
from osprey.engine.udf.base import UDFBase
from osprey.worker.lib.singletons import CONFIG

_OPEN_MODEL_CATEGORY = 'OpenModel'

# One shared client so repeated classify calls reuse the connection pool, mirroring
# the module-level resolver in the stdlib MXLookup UDF.
_session = requests.Session()


def _base_url() -> str:
    return CONFIG.instance().get_str('PIGEON_URL', 'http://localhost:8900').rstrip('/')


def _token() -> str:
    return CONFIG.instance().get_str('PIGEON_TOKEN', 'dev-token')


def _timeout_seconds() -> float:
    return CONFIG.instance().get_float('PIGEON_TIMEOUT_SECONDS', 10.0)


def classify(text: str, model: str, policy: str | None = None, media_url: str | None = None) -> float:
    """Score content against a Pigeon model and return the verdict score in [0, 1].

    ``text`` and/or ``media_url`` carry the content to judge; pass ``media_url`` to
    score an image against a multimodal base (e.g. shieldstral), optionally with
    ``text`` as a caption. When ``policy`` is given, Pigeon runs the base ``model``
    against that policy text at request time; when omitted, ``model`` names a policy
    bound server-side.

    Raises:
        ExpectedUdfException: on transport noise (timeout, connection refused). The
            signal is skipped quietly so the rule still evaluates without it.
        ExternalServiceException: when Pigeon rejects the request (e.g. unknown
            model, or an image sent to a text-only base) or returns a body we cannot
            read a score from. These are well-formed-but-broken contracts the rule
            author needs to see.
    """
    model_input: dict[str, object] = {'text': text}
    if media_url is not None:
        model_input['mediaUrl'] = media_url
    payload: dict[str, object] = {'model': model, 'input': model_input}
    if policy is not None:
        payload['policy'] = policy

    try:
        response = _session.post(
            f'{_base_url()}/v1/classify',
            json=payload,
            headers={'Authorization': f'Bearer {_token()}'},
            timeout=_timeout_seconds(),
        )
    except requests.RequestException as e:
        raise ExpectedUdfException() from e

    if response.status_code != 200:
        raise ExternalServiceException(
            f'Pigeon /v1/classify returned {response.status_code} for model {model!r}: {response.text[:200]}'
        )

    try:
        score = float(response.json()['results'][0]['score'])
    except (ValueError, KeyError, IndexError, TypeError) as e:
        raise ExternalServiceException(
            f'Pigeon /v1/classify returned an unreadable body for model {model!r}: {response.text[:200]}'
        ) from e

    return score


class ClassifyWithOpenModelArguments(ArgumentsBase):
    text: str
    """The content to score."""

    model: str
    """A seeded policy id, or a policy-steerable base model when `policy` is given."""

    policy: str | None = None
    """Policy text to apply at request time. Omit to use a server-side pre-bound policy."""

    media_url: str | None = None
    """URL of an image to score against a multimodal base (e.g. shieldstral)."""


class ClassifyWithOpenModel(UDFBase[ClassifyWithOpenModelArguments, float]):
    """Score content against a Pigeon open-model policy, returning a float in [0, 1]."""

    category = _OPEN_MODEL_CATEGORY
    execute_async = True

    def execute(self, execution_context: ExecutionContext, arguments: ClassifyWithOpenModelArguments) -> float:
        return classify(
            text=arguments.text,
            model=arguments.model,
            policy=arguments.policy,
            media_url=arguments.media_url,
        )
