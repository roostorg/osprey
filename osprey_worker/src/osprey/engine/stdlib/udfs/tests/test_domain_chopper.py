from collections.abc import Callable
from typing import Any

import pytest
from osprey.engine.ast_validator.validators.validate_call_kwargs import ValidateCallKwargs
from osprey.engine.conftest import ExecuteFunction
from osprey.engine.stdlib.udfs.domain_chopper import DomainChopper
from osprey.engine.udf.registry import UDFRegistry

pytestmark: list[Callable[[Any], Any]] = [
    pytest.mark.use_validators([ValidateCallKwargs]),
    pytest.mark.use_udf_registry(UDFRegistry.with_udfs(DomainChopper)),
]


@pytest.mark.parametrize(
    'urls, expected_result',
    [
        (['google.com'], ['google.com']),
        (['subdomain.example.com'], ['example.com']),
        (['www.example.co.uk'], ['example.co.uk']),
        (['ftp.anotherexample.org'], ['anotherexample.org']),
        (
            ['subdomain.example.com', 'google.com'],
            ['example.com', 'google.com'],
        ),
        # Multi-part public suffix
        (['mail.example.co.uk'], ['example.co.uk']),
        # Private suffixes count as suffixes, so each site is its own domain
        (['alice.github.io'], ['alice.github.io']),
        (['www.alice.github.io'], ['alice.github.io']),
        (['foo.blogspot.com'], ['foo.blogspot.com']),
        # A bare public suffix has no registrable domain
        (['co.uk'], ['']),
        (['github.io'], ['']),
        # Full URLs with scheme, credentials, port, path, query and fragment
        (['https://user:pw@sub.example.com:8443/path/x?q=1#frag'], ['example.com']),
        (['http://alice.github.io/blog'], ['alice.github.io']),
        (['example.com:8080'], ['example.com']),
        (['ftp://ftp.example.org/file'], ['example.org']),
        # Mixed case: only the suffix is lowercased
        (['Mail.Example.Co.UK'], ['Example.co.uk']),
        (['HTTPS://Sub.Example.COM:8080/Path'], ['Example.com']),
    ],
)
def test_domain_chopper_fld(execute: ExecuteFunction, urls: list, expected_result: list) -> None:
    assert execute(f'Domain = DomainChopper(urls={urls}, fld=True )') == {'Domain': expected_result}


@pytest.mark.parametrize(
    'urls',
    [
        ['example.notarealtld'],
        ['localhost'],
        ['not a url'],
        [''],
        ['192.168.0.1'],
        ['http://192.168.0.1/path'],
        ['google.com', 'example.notarealtld'],
    ],
)
def test_domain_chopper_fld_without_known_suffix(execute: ExecuteFunction, urls: list) -> None:
    assert execute(f'Domain = DomainChopper(urls={urls}, fld=True )') == {'Domain': None}
