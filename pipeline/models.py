from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True)
class Posting:
    """One job posting, normalised from any source's schema."""

    source: str
    external_id: str
    company: str          # slug from companies.yaml
    title: str
    url: str
    company_name: str | None = None
    location: str | None = None
    description: str | None = None

    @property
    def content_hash(self) -> str:
        """Stable fingerprint of the parts of a posting that matter for tagging.

        Used later to skip re-tagging when nothing meaningful changed.
        """
        parts = [self.title, self.location or "", self.description or ""]
        return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()
