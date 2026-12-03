"""UDFs for spotting messages that push people to install a lookalike package.

A common lure in developer communities is a message like "just run
`pip install reqeusts`" or a link to npmjs.com/package/expresss. The package is
one keystroke away from a popular one and ships malware in its install script.

`ExtractPackageInstalls` pulls the packages a message tells people to install, as
`pypi:<name>` or `npm:<name>`. `HasTyposquatPackage` checks those against known
typosquats and against popular package names they are one edit away from.
"""

import re

from osprey.engine.executor.execution_context import ExecutionContext
from osprey.engine.udf.arguments import ArgumentsBase
from osprey.engine.udf.base import UDFBase

# Install commands. The package list runs until the end of the line or a shell operator.
_INSTALL_COMMANDS = [
    ('pypi', re.compile(r'\b(?:python3?\s+-m\s+)?pip3?\s+install\s+([^\n;&|`]+)', re.IGNORECASE)),
    ('pypi', re.compile(r'\b(?:uv\s+pip\s+install|uv\s+add|poetry\s+add)\s+([^\n;&|`]+)', re.IGNORECASE)),
    (
        'npm',
        re.compile(r'\b(?:npm\s+(?:install|i|add)|yarn\s+add|pnpm\s+(?:add|install|i))\s+([^\n;&|`]+)', re.IGNORECASE),
    ),
]
# Registry links.
_REGISTRY_LINKS = [
    ('pypi', re.compile(r'pypi\.org/project/([A-Za-z0-9._-]+)', re.IGNORECASE)),
    ('npm', re.compile(r'npmjs\.com/package/((?:@[a-z0-9._~-]+/)?[a-z0-9._~-]+)', re.IGNORECASE)),
]
_PYPI_NAME = re.compile(r'^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?')
_NPM_NAME = re.compile(r'^(?:@[a-z0-9._~-]+/)?[a-z0-9._~-]+', re.IGNORECASE)


def normalize(ecosystem: str, name: str) -> str:
    """PyPI names compare per PEP 503 (case and -_. runs are equivalent); npm names are lowercase."""
    if ecosystem == 'pypi':
        return re.sub(r'[-_.]+', '-', name).lower()
    return name.lower()


def _names_from_args(ecosystem: str, args: str) -> list[str]:
    names = []
    for token in args.split():
        if token.startswith('-'):  # flags like -U, --upgrade, -g, --save-dev
            continue
        if '://' in token or token.startswith(('.', '/', '~')):  # URLs and local paths
            continue
        if ecosystem == 'pypi':
            match = _PYPI_NAME.match(token)  # drops version specifiers and extras: pkg==1.0, pkg[extra]
        else:
            # Drop a version or tag: pkg@1.2.3, @scope/pkg@latest (the scope's own @ stays).
            scope, at, rest = token.partition('/') if token.startswith('@') else ('', '', token)
            match = _NPM_NAME.match(scope + at + rest.split('@', 1)[0])
        if match:
            names.append(match.group(0))
    return names


def extract_package_installs(text: str) -> list[str]:
    """Packages a message tells people to install, as `<ecosystem>:<normalized name>`, in order, deduplicated."""
    found: list[str] = []
    for ecosystem, pattern in _INSTALL_COMMANDS:
        for match in pattern.finditer(text):
            found += [f'{ecosystem}:{normalize(ecosystem, n)}' for n in _names_from_args(ecosystem, match.group(1))]
    for ecosystem, pattern in _REGISTRY_LINKS:
        found += [f'{ecosystem}:{normalize(ecosystem, m.group(1))}' for m in pattern.finditer(text)]
    return list(dict.fromkeys(found))


# Known typosquats, from Soteria's (github.com/manu-j3400/Soteria) dependency rules.
KNOWN_TYPOSQUATS = {
    'pypi': {
        'colourama': 'colorama',
        'python-dateutils': 'python-dateutil',
        'python3-dateutil': 'python-dateutil',
        'reqeusts': 'requests',
        'requsets': 'requests',
        'requsts': 'requests',
        'numpys': 'numpy',
        'urlib3': 'urllib3',
    },
    'npm': {},
}

# A short list of heavily installed packages that typosquats imitate. Deployments
# should swap in a larger list (e.g. the top few thousand by downloads).
POPULAR = {
    'pypi': {
        'requests',
        'numpy',
        'pandas',
        'urllib3',
        'boto3',
        'botocore',
        'setuptools',
        'certifi',
        'python-dateutil',
        'colorama',
        'pyyaml',
        'cryptography',
        'django',
        'flask',
        'fastapi',
        'pydantic',
        'pillow',
        'matplotlib',
        'scipy',
        'scikit-learn',
        'tensorflow',
        'torch',
        'transformers',
        'openai',
        'beautifulsoup4',
        'selenium',
        'discord-py',
        'aiohttp',
        'httpx',
        'jinja2',
        'pytest',
        'sqlalchemy',
        'psycopg2',
        'websocket-client',
        'paramiko',
    },
    'npm': {
        'react',
        'react-dom',
        'express',
        'lodash',
        'axios',
        'chalk',
        'commander',
        'debug',
        'moment',
        'dotenv',
        'typescript',
        'webpack',
        'eslint',
        'prettier',
        'next',
        'vue',
        'discord.js',
        'request',
        'uuid',
        'colors',
        'jsonwebtoken',
        'mongoose',
        'socket.io',
        'body-parser',
        'cross-env',
        'node-fetch',
        'puppeteer',
    },
}


def _one_edit_apart(a: str, b: str) -> bool:
    """True if a and b differ by one insertion, deletion, substitution, or adjacent swap."""
    if a == b or abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        diffs = [i for i in range(len(a)) if a[i] != b[i]]
        if len(diffs) == 1:
            return True
        return (
            len(diffs) == 2 and diffs[1] == diffs[0] + 1 and a[diffs[0]] == b[diffs[1]] and a[diffs[1]] == b[diffs[0]]
        )
    short, long = (a, b) if len(a) < len(b) else (b, a)
    i = 0
    while i < len(short) and short[i] == long[i]:
        i += 1
    return short[i:] == long[i + 1 :]


def typosquat_target(package: str) -> str | None:
    """The popular package `package` (an `<ecosystem>:<name>` string) imitates, if any."""
    ecosystem, _, name = package.partition(':')
    popular = POPULAR.get(ecosystem, set())
    if name in popular:
        return None
    known = KNOWN_TYPOSQUATS.get(ecosystem, {}).get(name)
    if known:
        return known
    if len(name) < 5:  # short names are one edit from too many real packages
        return None
    for target in sorted(popular):
        if _one_edit_apart(name, target):
            return target
    return None


class ExtractPackageInstallsArguments(ArgumentsBase):
    text: str


class ExtractPackageInstalls(UDFBase[ExtractPackageInstallsArguments, list[str]]):
    """Packages a message tells people to install (pip/uv/poetry/npm/yarn/pnpm commands and
    pypi.org / npmjs.com links), as `pypi:<name>` or `npm:<name>`."""

    def execute(self, execution_context: ExecutionContext, arguments: ExtractPackageInstallsArguments) -> list[str]:
        return extract_package_installs(arguments.text)


class HasTyposquatPackageArguments(ArgumentsBase):
    packages: list[str]


class HasTyposquatPackage(UDFBase[HasTyposquatPackageArguments, bool]):
    """True if any package is a known typosquat or is one edit away from a popular package."""

    def execute(self, execution_context: ExecutionContext, arguments: HasTyposquatPackageArguments) -> bool:
        return any(typosquat_target(p) for p in arguments.packages)
