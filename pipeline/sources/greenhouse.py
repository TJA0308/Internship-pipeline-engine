from __future__ import annotations

from ..models import Posting
from ..text import html_to_text

SOURCE = "greenhouse"


def url(slug: str) -> str:
    # content=true includes the job description (entity-escaped HTML).
    return f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true"


def parse(slug: str, payload: dict) -> list[Posting]:
    postings = []
    for job in payload.get("jobs", []):
        location = (job.get("location") or {}).get("name")
        postings.append(
            Posting(
                source=SOURCE,
                external_id=str(job["id"]),
                company=slug,
                company_name=job.get("company_name"),
                title=job["title"].strip(),
                location=location,
                url=job["absolute_url"],
                description=html_to_text(job.get("content")),
            )
        )
    return postings
