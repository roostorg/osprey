import importlib
import socket
from collections.abc import Iterator
from typing import Any, NoReturn

import pytest
from osprey.engine.stdlib.udfs import _public_suffix


def _no_network(*args: Any, **kwargs: Any) -> NoReturn:
    raise AssertionError('the Public Suffix List extractor tried to use the network')


@pytest.fixture
def fresh_extractor(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """A newly built `EXTRACTOR`, so its first use (which loads the suffix list) happens under the test."""
    # Ignored when `suffix_list_urls` is passed explicitly, as it must be.
    monkeypatch.setenv('TLDEXTRACT_PUBLIC_SUFFIX_LIST_URLS', 'https://publicsuffix.org/list/public_suffix_list.dat')
    monkeypatch.setattr(socket, 'getaddrinfo', _no_network)
    monkeypatch.setattr(socket, 'create_connection', _no_network)
    monkeypatch.setattr(socket.socket, 'connect', _no_network)
    yield importlib.reload(_public_suffix).EXTRACTOR
    monkeypatch.undo()
    importlib.reload(_public_suffix)


def test_extractor_is_configured_offline() -> None:
    assert _public_suffix.EXTRACTOR.suffix_list_urls == ()
    assert _public_suffix.EXTRACTOR.include_psl_private_domains is True
    # `cache_dir=None` disables tldextract's on-disk cache.
    assert not _public_suffix.EXTRACTOR._cache.enabled


def test_extractor_loads_bundled_list_without_network(fresh_extractor: Any) -> None:
    extracted = fresh_extractor('https://bob.alice.github.io/path')

    assert (extracted.subdomain, extracted.domain, extracted.suffix) == ('bob', 'alice', 'github.io')
