from osprey.engine.executor.execution_context import ExpectedUdfException

from ._prelude import ArgumentsBase, ExecutionContext, UDFBase
from ._public_suffix import EXTRACTOR
from .categories import UdfCategories


class Arguments(ArgumentsBase):
    domain: str


class DomainTld(UDFBase[Arguments, str]):
    """Extract the top level domain from a domain name."""

    category = UdfCategories.DNS

    def execute(self, execution_context: ExecutionContext, arguments: Arguments) -> str:
        suffix = EXTRACTOR(arguments.domain).suffix
        if not suffix:
            raise ExpectedUdfException()
        return suffix.lower()
