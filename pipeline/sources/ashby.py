from __future__ import annotations

from ..models import Posting

SOURCE = "ashby"


def url(slug: str) -> str:
    return f"https://api.ashbyhq.com/posting-api/job-board/{slug}"


def parse(slug: str, payload: dict) -> list[Posting]:
    postings = []
    for job in payload.get("jobs", []):
        # Unlisted jobs are not shown on the public board; skip them.
        if not job.get("isListed", True):
            continue
        postings.append(
            Posting(
                source=SOURCE,
                external_id=job["id"],
                company=slug,
                title=job["title"].strip(),
                location=job.get("location"),
                url=job["jobUrl"],
                description=job.get("descriptionPlain"),
            )
        )
    return postings
