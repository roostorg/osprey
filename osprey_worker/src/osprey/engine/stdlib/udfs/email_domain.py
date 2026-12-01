from osprey.engine.executor.execution_context import ExpectedUdfException

from ._prelude import ArgumentsBase, ExecutionContext, UDFBase
from ._public_suffix import EXTRACTOR
from .categories import UdfCategories


class Arguments(ArgumentsBase):
    email: str


class EmailDomain(UDFBase[Arguments, str]):
    """Extracts the Domain from an email address."""

    category = UdfCategories.EMAIL

    def execute(self, execution_context: ExecutionContext, arguments: Arguments) -> str:
        split_email = arguments.email.rsplit('@', 1)
        if len(split_email) != 2:
            raise ExpectedUdfException()

        normalized_domain = split_email[1].lower()
        if not normalized_domain:
            raise ExpectedUdfException()

        # Fall back to the whole domain when it has no known public suffix, or is itself one.
        extracted = EXTRACTOR(normalized_domain)
        if extracted.suffix and extracted.domain:
            return extracted.top_domain_under_public_suffix

        return normalized_domain


class EmailSubdomain(UDFBase[Arguments, str]):
    """Extracts the Domain with subdomains from an email address."""

    category = UdfCategories.EMAIL

    def execute(self, execution_context: ExecutionContext, arguments: Arguments) -> str:
        split_email = arguments.email.rsplit('@', 1)

        if len(split_email) != 2 or not split_email[1]:
            raise ExpectedUdfException()

        normalized_domain = split_email[1].lower()

        return normalized_domain
