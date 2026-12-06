from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from .sources import ADAPTERS

DEFAULT_PATH = Path(__file__).resolve().parent.parent / "companies.yaml"


@dataclass(frozen=True)
class Company:
    name: str
    ats: str
    slug: str


def load_companies(path: Path = DEFAULT_PATH) -> list[Company]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    companies = []
    seen = set()
    for entry in data["companies"]:
        company = Company(name=entry["name"], ats=entry["ats"], slug=entry["slug"])
        if company.ats not in ADAPTERS:
            raise ValueError(f"{company.name}: unknown ats {company.ats!r} (expected one of {sorted(ADAPTERS)})")
        key = (company.ats, company.slug)
        if key in seen:
            raise ValueError(f"duplicate entry for {key}")
        seen.add(key)
        companies.append(company)
    return companies
