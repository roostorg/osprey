"""Shared Public Suffix List lookups for the domain UDFs."""

from tldextract import TLDExtract

# One extractor for the whole process. It is configured to never touch the network or
# the filesystem:
# - `suffix_list_urls=()` uses only the Public Suffix List snapshot bundled with
#   tldextract. By default tldextract downloads the list from publicsuffix.org the
#   first time it is used, which would have workers calling out to the internet.
# - `cache_dir=None` disables tldextract's on-disk cache.
# - `include_psl_private_domains=True` treats private suffixes such as `github.io` and
#   `blogspot.com` as suffixes, so `alice.github.io` is its own registrable domain
#   rather than everyone on GitHub Pages sharing `github.io`.
EXTRACTOR = TLDExtract(
    cache_dir=None,
    suffix_list_urls=(),
    fallback_to_snapshot=True,
    include_psl_private_domains=True,
)
