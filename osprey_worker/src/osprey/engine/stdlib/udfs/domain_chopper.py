from osprey.engine.executor.execution_context import ExpectedUdfException

from ._prelude import ArgumentsBase, ConstExpr, ExecutionContext, UDFBase
from ._public_suffix import EXTRACTOR
from .categories import UdfCategories


class DomainChopperArguments(ArgumentsBase):
    urls: list[str]
    fld: ConstExpr[bool] = ConstExpr.for_default('fld', False)


class DomainChopper(UDFBase[DomainChopperArguments, list[str]]):
    """Parses an list of valid URLs or Domains and returns a requested
    formatting of the Domains or URLs within, chopping the rest."""

    category = UdfCategories.DNS

    @staticmethod
    def _get_fld(domain: str) -> str:
        extracted = EXTRACTOR(domain)

        if not extracted.suffix:
            raise ExpectedUdfException(f'No TLD found for domain {domain}')

        # The input is itself a public suffix (e.g. `co.uk`), so it has no registrable domain.
        if not extracted.domain:
            return ''

        # Only the suffix is lowercased, matching the `tld` library this replaced.
        return f'{extracted.domain}.{extracted.suffix.lower()}'

    def execute(self, execution_context: ExecutionContext, arguments: DomainChopperArguments) -> list[str]:
        normalized_result = []

        # for list of domains parse out and return the fld + tld only
        if arguments.fld:
            for domain in arguments.urls:
                normalized_result.append(self._get_fld(domain))

        return normalized_result
