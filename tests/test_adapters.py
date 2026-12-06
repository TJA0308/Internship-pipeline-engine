from __future__ import annotations

from pipeline.sources import ashby, greenhouse, lever
from pipeline.text import html_to_text

GREENHOUSE = {
    "jobs": [
        {
            "id": 5456619008,
            "title": " Software Engineer Intern ",
            "company_name": "Acme",
            "absolute_url": "https://job-boards.greenhouse.io/acme/jobs/5456619008",
            "location": {"name": "San Francisco, CA"},
            "content": "&lt;p&gt;Build &lt;b&gt;things&lt;/b&gt;&lt;/p&gt;&lt;ul&gt;&lt;li&gt;Python&lt;/li&gt;&lt;/ul&gt;",
        },
        {
            "id": 2,
            "title": "Designer",
            "absolute_url": "https://job-boards.greenhouse.io/acme/jobs/2",
            "location": None,
        },
    ]
}

LEVER = [
    {
        "id": "6ed76ce8-4156-4b60-b120-403538bd66cd",
        "text": "Backend Intern",
        "hostedUrl": "https://jobs.lever.co/acme/6ed76ce8",
        "categories": {"location": "New York, NY", "team": "Eng", "commitment": "Intern"},
        "descriptionPlain": "About the role",
        "additionalPlain": "Equal opportunity employer",
    }
]

ASHBY = {
    "jobs": [
        {
            "id": "d3bc1ced-3ce4-4086-a050-555055dbb1ff",
            "title": "ML Intern",
            "location": "Remote",
            "jobUrl": "https://jobs.ashbyhq.com/acme/d3bc1ced",
            "descriptionPlain": "Train models",
            "isListed": True,
        },
        {
            "id": "unlisted",
            "title": "Secret Role",
            "location": "Remote",
            "jobUrl": "https://jobs.ashbyhq.com/acme/unlisted",
            "descriptionPlain": "Hidden",
            "isListed": False,
        },
    ]
}


def test_greenhouse_normalises_and_unescapes_html():
    postings = greenhouse.parse("acme", GREENHOUSE)
    assert len(postings) == 2
    first = postings[0]
    assert (first.source, first.external_id, first.company) == ("greenhouse", "5456619008", "acme")
    assert first.title == "Software Engineer Intern"
    assert first.location == "San Francisco, CA"
    assert "<" not in first.description and "Build things" in first.description
    assert postings[1].location is None


def test_lever_joins_description_parts():
    (p,) = lever.parse("acme", LEVER)
    assert p.external_id == "6ed76ce8-4156-4b60-b120-403538bd66cd"
    assert p.location == "New York, NY"
    assert p.description == "About the role\n\nEqual opportunity employer"


def test_ashby_skips_unlisted():
    postings = ashby.parse("acme", ASHBY)
    assert [p.title for p in postings] == ["ML Intern"]


def test_content_hash_is_stable_and_sensitive():
    a, b = greenhouse.parse("acme", GREENHOUSE)
    assert a.content_hash == greenhouse.parse("acme", GREENHOUSE)[0].content_hash
    assert a.content_hash != b.content_hash


def test_html_to_text_handles_plain_and_empty():
    assert html_to_text(None) == ""
    assert html_to_text("<p>a</p><p>b</p>") == "a\n\nb"
