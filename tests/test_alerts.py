from __future__ import annotations

import pytest

from pipeline.alerts import Profile, load_profile, send_alerts
from pipeline.env import load_env
from pipeline.models import Posting
from pipeline.store import sync_company

PROFILE = load_profile()


def posting(ext_id: str, title: str, company: str) -> Posting:
    return Posting(source="greenhouse", external_id=ext_id, company=company, title=title,
                   url=f"https://example.com/{ext_id}", location="Remote", description="d")


def add(conn, ext_id: str, title: str) -> None:
    """A posting that appears after its company was first fetched."""
    company = f"co{ext_id}"
    old = posting(f"old-{ext_id}", "Office Manager", company)
    sync_company(conn, "greenhouse", company, [old])
    sync_company(conn, "greenhouse", company, [old, posting(ext_id, title, company)])


@pytest.mark.parametrize("title", [
    "Software Engineer Intern", "Machine Learning Research Intern",
    "Software Engineering Intern, iOS", "PhD Intern, Data Science (2027)",
])
def test_tech_titles_match(title):
    assert PROFILE.matches(title)


@pytest.mark.parametrize("title", [
    "Legal Intern, Privacy", "Sales Development Intern", "Product Design Intern",
    "Finance Operator Intern",
])
def test_other_titles_do_not_match(title):
    assert not PROFILE.matches(title)


def test_exclude_wins():
    assert not Profile(("engineer",), ("phd",)).matches("PhD Engineer Intern")


def test_each_matching_internship_is_sent_once(conn):
    add(conn, "1", "Software Engineer Intern")
    add(conn, "2", "Legal Intern")
    add(conn, "3", "Senior Software Engineer")
    sent: list[str] = []

    assert send_alerts(conn, sent.append, PROFILE) == 1
    assert send_alerts(conn, sent.append, PROFILE) == 0
    assert len(sent) == 1 and "example.com/1" in sent[0]


def test_first_fetch_of_a_company_is_not_news(conn):
    """On a new database, or for a newly added company, everything listed already is old."""
    first = posting("1", "Software Engineer Intern", "acme")
    sync_company(conn, "greenhouse", "acme", [first])
    sent: list[str] = []
    assert send_alerts(conn, sent.append, PROFILE) == 0

    sync_company(conn, "greenhouse", "acme", [first, posting("2", "Software Engineer Intern", "acme")])
    assert send_alerts(conn, sent.append, PROFILE) == 1
    assert "example.com/2" in sent[0] and "example.com/1>" not in sent[0]


def test_failed_send_is_retried(conn):
    add(conn, "1", "Software Engineer Intern")

    def boom(_):
        raise RuntimeError("discord down")

    with pytest.raises(RuntimeError):
        send_alerts(conn, boom, PROFILE)
    assert send_alerts(conn, lambda _: None, PROFILE) == 1


def test_overflow_goes_out_in_the_next_message(conn):
    for i in range(60):
        add(conn, str(i), "Software Engineer Intern")
    sent: list[str] = []
    while send_alerts(conn, sent.append, PROFILE):
        pass

    assert len(sent) > 1 and all(len(m) <= 1900 for m in sent)
    assert sum(m.count("<https://") for m in sent) == 60


def test_env_file_does_not_override_real_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("ALREADY_SET", "real")
    monkeypatch.setenv("FROM_FILE", "")
    monkeypatch.delenv("FROM_FILE")
    env = tmp_path / ".env"
    env.write_text('# c\nALREADY_SET=file\nFROM_FILE="abc"\n', encoding="utf-8")

    load_env(env)

    import os
    assert (os.environ["ALREADY_SET"], os.environ["FROM_FILE"]) == ("real", "abc")
