"""UDFs for spotting messages that push people to install a lookalike package.

A common lure in developer communities is a message like "just run
`pip install reqeusts`" or a link to npmjs.com/package/expresss. The package is
one keystroke away from a popular one and ships malware in its install script.

`ExtractPackageInstalls` pulls the packages a message tells people to install, as
`pypi:<name>` or `npm:<name>`. `HasTyposquatPackage` checks those against known
typosquats and against popular package names they are one edit away from.
"""

import re
import shlex

from osprey.engine.executor.execution_context import ExecutionContext
from osprey.engine.udf.arguments import ArgumentsBase
from osprey.engine.udf.base import UDFBase

# Install commands. Each line is split once into shell command segments (see _segments), and
# each segment is searched for one install command whose arguments run to the segment's end.
# Redirections are handled per token, since < and > also appear in quoted version ranges.
_SHELL_OPERATORS = ';&|`'
_REDIRECTION = re.compile(r'^[0-9&]*[<>]')
_INSTALL_COMMANDS = [
    ('pypi', re.compile(r'\b(?:python3?\s+-m\s+)?pip3?\s+install\s+', re.IGNORECASE)),
    ('pypi', re.compile(r'\b(?:uv\s+pip\s+install|uv\s+add|poetry\s+add)\s+', re.IGNORECASE)),
    (
        'npm',
        re.compile(r'\b(?:npm\s+(?:install|i|add)|yarn\s+add|pnpm\s+(?:add|install|i))\s+', re.IGNORECASE),
    ),
]
# Registry links. The host must start the URL (or follow a scheme), so evilpypi.org doesn't match.
_REGISTRY_LINKS = [
    (
        'pypi',
        re.compile(r'(?<![\w.-])(?:https?://)?(?:www\.)?pypi\.org/project/([A-Za-z0-9._-]+)', re.IGNORECASE),
    ),
    (
        'npm',
        re.compile(
            r'(?<![\w.-])(?:https?://)?(?:www\.)?npmjs\.com/package/((?:@[a-z0-9._~-]+/)?[a-z0-9._~-]+)', re.IGNORECASE
        ),
    ),
]
# Options whose next argument is a file, URL or path rather than a package name.
_OPTIONS_WITH_VALUE = {
    '-r',
    '--requirement',
    '-c',
    '--constraint',
    '-e',
    '--editable',
    '-i',
    '--index-url',
    '--extra-index-url',
    '-f',
    '--find-links',
    '-t',
    '--target',
    '--prefix',
    '--root',
    '--registry',
    '-C',
    '--cwd',
    '--group',
    '-G',
}
# Characters that end a sentence or wrap a name in prose, not part of a package name.
_WRAPPING = '\'"()[]{}<>,;:!?'
_PYPI_NAME = re.compile(r'^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?')
_NPM_NAME = re.compile(r'^(?:@[a-z0-9._~-]+/)?[a-z0-9._~-]+', re.IGNORECASE)


def normalize(ecosystem: str, name: str) -> str:
    """PyPI names compare per PEP 503 (case and -_. runs are equivalent); npm names are lowercase."""
    if ecosystem == 'pypi':
        return re.sub(r'[-_.]+', '-', name).lower()
    return name.lower()


def _clean(ecosystem: str, name: str) -> str:
    """Drop a trailing sentence period: `npm i express.` installs express, not `express.`.

    Hyphens, underscores and tildes stay: they can end a real (or lookalike) npm name.
    """
    return name.rstrip('.') if ecosystem == 'npm' else name


def _lex(line: str, quotes: bool, literal: int) -> tuple[list[tuple[int, str, list[bool]]], int]:
    """One pass of _segments. Returns the segments and the index of an unclosed quote (-1 if none)."""
    segments: list[tuple[int, str, list[bool]]] = []
    start = 0
    quoted: list[bool] = []
    quote = ''
    opened_at = -1
    escaped = False

    def close(end: int) -> None:
        if end > start:
            segments.append((start, line[start:end], quoted[: end - start]))

    for i, ch in enumerate(line):
        if escaped:
            escaped = False
        elif ch == '\\' and quote != "'":  # no escapes inside single quotes
            escaped = True
        elif quote:
            if ch == quote:
                quote = ''
        elif ch in '\'"' and quotes and i != literal and not (ch == "'" and i > 0 and line[i - 1].isalnum()):
            quote, opened_at = ch, i  # an apostrophe inside a word (don't, it's) is not a quote
        elif ch == '#' and (i == 0 or line[i - 1].isspace()):
            close(i)
            return segments, -1
        elif ch in _SHELL_OPERATORS or (ch == ',' and (i + 1 == len(line) or line[i + 1].isspace())):
            close(i)
            start, quoted = i + 1, []
            continue
        quoted.append(bool(quote) and ch != quote)
    close(len(line))
    return segments, opened_at if quote else -1


def _segments(line: str) -> list[tuple[int, str, list[bool]]]:
    """Split one line into shell command segments, honouring quoting.

    Outside quotes, a segment ends at a shell operator or at a comma followed by whitespace
    (prose: "pip install foo, then ..."), and a `#` that starts a word ends the line (a
    comment; `#` inside a word, like a URL fragment, stays). Inside quotes none of these
    apply, so "requests>=2, <3" stays one argument. A backslash escapes the next character
    outside quotes and inside double quotes (as in sh), so \\" or \\' does not open or close
    a quote. Each segment comes with its offset in the line and, per character, whether it
    sits inside quotes, so commands quoted as arguments are not picked up.

    Text is often prose, not shell: an apostrophe inside a word never opens a quote, and a
    quote still open at the end of the line is read as a literal character (then, if that
    leaves another one open, quoting is ignored for the line). At most three linear passes.
    """
    segments, unclosed = _lex(line, quotes=True, literal=-1)
    if unclosed >= 0:
        segments, still = _lex(line, quotes=True, literal=unclosed)
        if still >= 0:
            segments, _ = _lex(line, quotes=False, literal=-1)
    return segments


def _install_command(segment: str, quoted: list[bool]) -> tuple[str, int, str] | None:
    """The first install command in a segment that starts outside quotes: ecosystem, offset, args."""
    best: tuple[str, int, str] | None = None
    for ecosystem, pattern in _INSTALL_COMMANDS:
        for match in pattern.finditer(segment):
            if not quoted[match.start()]:
                if best is None or match.start() < best[1]:
                    best = (ecosystem, match.start(), segment[match.end() :])
                break
    return best


def _tokens(args: str) -> list[str]:
    try:
        return shlex.split(args)  # handles quoted names: pip install "reqeusts"
    except ValueError:  # unbalanced quote in free text
        return args.split()


def _names_from_args(ecosystem: str, args: str) -> list[str]:
    names = []
    skip_next = False
    for token in _tokens(args):
        if _REDIRECTION.match(token):  # > log.txt, 2>&1, <input: the rest isn't packages
            break
        token = token.strip(_WRAPPING)
        if skip_next:
            skip_next = False
            continue
        if token in _OPTIONS_WITH_VALUE:  # -r requirements.txt, -i https://...
            skip_next = True
            continue
        if not token or token.startswith('-'):  # flags like -U, --upgrade, -g, --save-dev, -rreqs.txt
            continue
        if '://' in token or token.startswith(('.', '/', '~')):  # URLs and local paths
            continue
        if '/' in token and not (ecosystem == 'npm' and token.startswith('@')):  # pkg/subdir paths, user/repo
            continue
        if ecosystem == 'pypi':
            match = _PYPI_NAME.match(token)  # drops version specifiers and extras: pkg==1.0, pkg[extra]
        else:
            # Drop a version or tag: pkg@1.2.3, @scope/pkg@latest (the scope's own @ stays).
            scope, at, rest = token.partition('/') if token.startswith('@') else ('', '', token)
            match = _NPM_NAME.match(scope + at + rest.split('@', 1)[0])
        if match and _clean(ecosystem, match.group(0)):
            names.append(_clean(ecosystem, match.group(0)))
    return names


def extract_package_installs(text: str) -> list[str]:
    """Packages a message tells people to install, as `<ecosystem>:<normalized name>`, in order, deduplicated."""
    found: list[tuple[int, str]] = []
    line_start = 0
    for line in text.split('\n'):
        for offset, segment, quoted in _segments(line):
            command = _install_command(segment, quoted)
            if command:
                ecosystem, position, args = command
                where = line_start + offset + position
                found += [(where, f'{ecosystem}:{normalize(ecosystem, n)}') for n in _names_from_args(ecosystem, args)]
        line_start += len(line) + 1
    for ecosystem, pattern in _REGISTRY_LINKS:
        for match in pattern.finditer(text):
            name = _clean(ecosystem, match.group(1)).rstrip('.')
            if name:
                found.append((match.start(), f'{ecosystem}:{normalize(ecosystem, name)}'))
    found.sort(key=lambda item: item[0])  # stable: names from one command keep their order
    return list(dict.fromkeys(package for _, package in found))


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


# Real packages that happen to be one edit from a popular name. Deployments that swap in a
# larger popular list should extend this too.
LEGITIMATE_NEIGHBOURS = {
    'pypi': {
        'psycopg',  # psycopg 3, vs psycopg2
        'scapy',  # vs scipy
        'djongo',  # vs django
    },
    'npm': {
        'color',  # vs colors
        'preact',  # vs react
        'tslint',  # vs eslint
        'dotenvx',  # vs dotenv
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
    if name in popular or name in LEGITIMATE_NEIGHBOURS.get(ecosystem, set()):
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
