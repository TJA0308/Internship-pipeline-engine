from __future__ import annotations

from ..models import Posting

SOURCE = "lever"


def url(slug: str) -> str:
    return f"https://api.lever.co/v0/postings/{slug}?mode=json"


def parse(slug: str, payload: list) -> list[Posting]:
    postings = []
    for job in payload:
        categories = job.get("categories") or {}
        description = "\n\n".join(
            part for part in (job.get("descriptionPlain"), job.get("additionalPlain")) if part
        )
        postings.append(
            Posting(
                source=SOURCE,
                external_id=job["id"],
                company=slug,
                title=job["text"].strip(),
                location=categories.get("location"),
                url=job["hostedUrl"],
                description=description,
            )
        )
    return postings
