"""One module per ATS. Each exposes:

    url(slug) -> str                      the public, keyless endpoint
    parse(slug, payload) -> list[Posting] pure function: JSON in, normalised postings out

Keeping parse() pure means the adapters are tested against saved JSON, no network.
"""
from __future__ import annotations

from types import ModuleType

from . import ashby, greenhouse, lever

ADAPTERS: dict[str, ModuleType] = {
    "greenhouse": greenhouse,
    "lever": lever,
    "ashby": ashby,
}
