import json
import threading
from datetime import datetime, timezone

import httpx
import pytest

from pipeline import db, web
from pipeline.alerts import Match
from pipeline.web import Application, guess_term, render, set_applied


def match(id=1, title="Software Engineer Intern", url="https://example.com/job", company="Acme"):
    return Match(id, company, title, "Remote", url, datetime(2027, 1, 1, tzinfo=timezone.utc))


def add_posting(conn, title="Software Engineer Intern (Summer 2027)"):
    return conn.execute(
        "INSERT INTO postings (source, external_id, company, title, url, content_hash) "
        "VALUES ('lever', %s, 'acme', %s, 'https://example.com/job', 'h') RETURNING id",
        (title, title),
    ).fetchone()[0]


def test_lists_each_role_with_its_link():
    page = render([match()])
    assert 'href="https://example.com/job"' in page
    assert "Software Engineer Intern" in page
    assert '<option value="Acme">' in page


def test_job_board_text_cannot_inject_html_or_script_links():
    page = render([match(title="<script>alert(1)</script> __ROWS__", url="javascript:alert(1)")])
    assert "<script>alert(1)" not in page
    assert "javascript:alert" not in page
    assert page.count("<tr data-id") == 1


@pytest.mark.parametrize("title, term", [
    ("SWE Intern (Summer 2027)", "Summer 2027"),
    ("2027 Summer Intern", "Summer 2027"),
    ("Engineering Intern, Fall 2027", "Fall 2027"),
    ("Intern - Summer/Fall 2027", "Fall 2027"),
    ("Summer 2027 or Fall 2027 Intern", "Not stated"),
    ("Software Engineer Intern", "Not stated"),
])
def test_guess_term(title, term):
    assert guess_term(title) == term


def test_an_applied_role_that_closed_stays_listed():
    applied = {7: (match(id=7), Application("Fall 2027", datetime.now(timezone.utc), closed=True))}
    page = render([], applied)
    assert "(closed)" in page and " checked" in page and "<option selected>Fall 2027</option>" in page


def test_tick_change_term_and_untick(conn):
    posting_id = add_posting(conn)
    set_applied(conn, posting_id, True, "Summer 2027")
    first = web.applications(conn)[posting_id][1]
    set_applied(conn, posting_id, True, "Fall 2027")
    second = web.applications(conn)[posting_id][1]
    assert (second.term, second.applied_at) == ("Fall 2027", first.applied_at)
    set_applied(conn, posting_id, False, "Fall 2027")
    assert web.applications(conn) == {}
    with pytest.raises(ValueError):
        set_applied(conn, posting_id, True, "whenever")


def test_saving_over_http_and_refusing_other_sites(conn, pg_url, monkeypatch):
    monkeypatch.setattr(db, "database_url", lambda: pg_url)
    posting_id = add_posting(conn)
    server = web.Server(("127.0.0.1", 0), web.Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    body = {"id": posting_id, "applied": True, "term": "Summer 2027"}
    try:
        assert httpx.post(f"{base}/applied", data={"id": posting_id}).status_code == 403
        assert httpx.get(base, headers={"Host": "evil.example"}).status_code == 403
        assert web.applications(conn) == {}
        assert httpx.post(f"{base}/applied", content=json.dumps(body),
                          headers={"Content-Type": "application/json"}).status_code == 204
        assert posting_id in web.applications(conn)
        assert " checked" in httpx.get(base).text
    finally:
        server.shutdown()
        server.server_close()
