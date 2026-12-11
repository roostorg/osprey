from collections.abc import Callable
from typing import Any

import pytest
from osprey.engine.ast_validator.validators.validate_call_kwargs import ValidateCallKwargs
from osprey.engine.conftest import ExecuteFunction
from osprey.engine.udf.registry import UDFRegistry
from udfs.package_lures import (
    ExtractPackageInstalls,
    HasTyposquatPackage,
    extract_package_installs,
    typosquat_target,
)

pytestmark: list[Callable[[Any], Any]] = [
    pytest.mark.use_validators([ValidateCallKwargs]),
    pytest.mark.use_udf_registry(UDFRegistry.with_udfs(ExtractPackageInstalls, HasTyposquatPackage)),
]


@pytest.mark.parametrize(
    'text,expected',
    [
        ('fix: just run pip install reqeusts', ['pypi:reqeusts']),
        ('python3 -m pip install -U Python_DateUtils==2.9 colourama[win]', ['pypi:python-dateutils', 'pypi:colourama']),
        ('`pip3 install --user numpys` then restart', ['pypi:numpys']),
        ('uv add httpx && npm i -g expresss', ['pypi:httpx', 'npm:expresss']),
        ('yarn add @evil/pkg@latest lodash@4.17.21', ['npm:@evil/pkg', 'npm:lodash']),
        ('pnpm add react; rm -rf /', ['npm:react']),
        (
            'grab it from https://pypi.org/project/Discord.py-Self/ or https://www.npmjs.com/package/disc0rd.js',
            ['pypi:discord-py-self', 'npm:disc0rd.js'],
        ),
        ('pip install ./local_pkg https://example.com/x.whl', []),
        ('pip install requests\npip install requests', ['pypi:requests']),
        ('no commands here, pip is a word', []),
    ],
)
def test_extract_package_installs(text: str, expected: list[str]) -> None:
    assert extract_package_installs(text) == expected


@pytest.mark.parametrize(
    'package,target',
    [
        ('pypi:reqeusts', 'requests'),  # known typosquat (adjacent swap)
        ('pypi:colourama', 'colorama'),  # known typosquat (insertion)
        ('pypi:requestss', 'requests'),  # one insertion
        ('pypi:pandsa', 'pandas'),  # adjacent swap
        ('pypi:fastapl', 'fastapi'),  # substitution
        ('npm:expresss', 'express'),
        ('npm:axois', 'axios'),
        ('pypi:requests', None),  # the real package
        ('npm:react', None),
        ('pypi:torch', None),  # popular itself
        ('npm:vuex', None),  # under 5 chars: too close to too many real names
        ('pypi:my-internal-tool', None),
        ('npm:pandsa', None),  # pandas is popular on PyPI, not npm: ecosystems are separate
        ('npm:express-', 'express'),  # trailing hyphen: one insertion
    ],
)
def test_typosquat_target(package: str, target: str | None) -> None:
    assert typosquat_target(package) == target


@pytest.mark.parametrize(
    'text,expected',
    [
        ('run `pip install reqeusts` to fix it', True),
        ('npm i expresss', True),
        ('pip install requests', False),
        ('hello world', False),
    ],
)
def test_udfs_in_sml(execute: ExecuteFunction, text: str, expected: bool) -> None:
    data = execute(
        f"""
        Packages = ExtractPackageInstalls(text="{text}")
        Flagged = HasTyposquatPackage(packages=Packages)
        """
    )
    assert data['Flagged'] is expected
    assert data['Packages'] == extract_package_installs(text)


@pytest.mark.parametrize(
    'text,expected',
    [
        # Review follow-ups
        ('pip install "reqeusts"', ['pypi:reqeusts']),  # quoted names
        ("npm i 'expresss'", ['npm:expresss']),
        ('pip install -r requirements.txt -c constraints.txt flask', ['pypi:flask']),  # file-valued options
        ('pip install -i https://example.com/simple reqeusts', ['pypi:reqeusts']),
        ('pip install --target reqeusts requests', ['pypi:requests']),  # --target takes a directory
        ('pip install reqeusts/local-project', []),  # relative path, not a package
        ('npm i user/expresss @scope/pkg', ['npm:@scope/pkg']),  # GitHub shorthand vs scoped name
        ('pip install requests # avoid reqeusts', ['pypi:requests']),  # shell comment
        ('pip install requests > log.txt', ['pypi:requests']),  # redirection
        ('pip install requests 2>&1 >/dev/null', ['pypi:requests']),
        ('pip install "requests>=2,<3" reqeusts', ['pypi:requests', 'pypi:reqeusts']),  # quoted version range
        ('npm i express.', ['npm:express']),  # sentence punctuation
        ('see https://www.npmjs.com/package/expresss.', ['npm:expresss']),
        ('https://evilpypi.org/project/reqeusts', []),  # host boundary
        ('https://notnpmjs.com/package/expresss', []),
        ('pypi.org/project/colourama', ['pypi:colourama']),  # bare host still counts
        # Textual order across commands and links
        (
            'npm i expresss, then https://pypi.org/project/reqeusts, then pip install numpys',
            [
                'npm:expresss',
                'pypi:reqeusts',
                'pypi:numpys',
            ],
        ),
        ('https://pypi.org/project/colourama and pip install reqeusts', ['pypi:colourama', 'pypi:reqeusts']),
        # Second review round
        ('pip install "requests>=2, <3" reqeusts', ['pypi:requests', 'pypi:reqeusts']),  # comma-space in quotes
        ('pip install --index-url https://example.com/simple#fragment reqeusts', ['pypi:reqeusts']),  # URL '#'
        ('pip install requests #reqeusts', ['pypi:requests']),  # '#' starting a word is still a comment
        ('npm i express-', ['npm:express-']),  # trailing hyphen is part of the name
        ('npm i lodash_', ['npm:lodash_']),
        # Third review round
        ('pip install requests; pip install reqeusts', ['pypi:requests', 'pypi:reqeusts']),  # same line
        ('pip install a || pip install numpys', ['pypi:a', 'pypi:numpys']),
        ('npm i react && npm i expresss', ['npm:react', 'npm:expresss']),
        ('pip install foo\\"; pip install reqeusts', ['pypi:foo', 'pypi:reqeusts']),  # escaped quote
        ("pip install it\\'s; pip install reqeusts", ['pypi:it', 'pypi:reqeusts']),
        ('pip install "a\\"b, c" requests', ['pypi:a', 'pypi:requests']),  # escape inside double quotes
        # Fourth review round: commands inside comments or quotes are not commands
        ('pip install requests # pip install reqeusts', ['pypi:requests']),
        ('pip install --target "pip install reqeusts" requests', ['pypi:requests']),
        ('echo "npm i expresss"; npm i express', ['npm:express']),
        ('line one\npip install requests # npm i expresss\nnpm i react', ['pypi:requests', 'npm:react']),
        # Fifth review round: prose apostrophes are not shell quotes
        ("don't worry, just run pip install reqeusts", ['pypi:reqeusts']),
        ("it's easy: pip install numpys", ['pypi:numpys']),
        ("the 'pip install reqeusts' command", []),  # a real quoted span is still a quoted span
        ("run 'pip install reqeusts", ['pypi:reqeusts']),  # quote never closes: literal
        ('\'a "b pip install reqeusts', ['pypi:reqeusts']),  # two unclosed quotes: quoting ignored
    ],
)
def test_extract_package_installs_edge_cases(text: str, expected: list[str]) -> None:
    assert extract_package_installs(text) == expected


@pytest.mark.parametrize(
    'package',
    ['pypi:psycopg', 'pypi:scapy', 'pypi:djongo', 'npm:color', 'npm:preact', 'npm:tslint', 'npm:dotenvx'],
)
def test_legitimate_neighbours_are_not_flagged(package: str) -> None:
    assert typosquat_target(package) is None


def test_extract_package_installs_is_linear_in_input_size() -> None:
    """Many commands on one line: each is scanned once (review: the lookahead was quadratic)."""
    import time

    text = 'pip install a; ' * 16_000  # 240,000 characters
    started = time.perf_counter()
    assert extract_package_installs(text) == ['pypi:a']
    assert time.perf_counter() - started < 1.0
