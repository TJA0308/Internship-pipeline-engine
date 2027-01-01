"""A page listing open matching internships, where you tick off the ones you applied to.

    python -m pipeline.web            # serve http://localhost:8777
    python -m pipeline.web --open     # same, and open it in the browser

For a double-click shortcut on Windows, point it at pythonw.exe (no console window) with
`-m pipeline.web --open --start-container <database container>`.

Only this computer can reach it.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import socket
import subprocess
import sys
import webbrowser
from dataclasses import dataclass
from datetime import datetime
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

from . import db
from .alerts import Match, load_profile, open_matches

PORT = 8777
NO_TERM = "Not stated"
TERMS = ("Summer 2027", "Fall 2027", "Spring 2027", "Winter 2027", "Summer 2028", NO_TERM)


@dataclass(frozen=True)
class Application:
    term: str
    applied_at: datetime
    closed: bool = False


def guess_term(title: str) -> str:
    """The term a title names, if it names exactly one of the known ones."""
    found = [
        term for term in TERMS[:-1]
        if re.search(r"\b{0}\b\W*{1}|{1}\W*\b{0}\b".format(*term.split()), title, re.IGNORECASE)
    ]
    return found[0] if len(found) == 1 else NO_TERM


def applications(conn: psycopg.Connection) -> dict[int, tuple[Match, Application]]:
    """Everything applied to, including roles that have since closed."""
    rows = conn.execute(
        """
        SELECT p.id, coalesce(p.company_name, p.company), p.title, p.location, p.url, p.first_seen,
               a.term, a.applied_at, p.closed_at IS NOT NULL
        FROM applications a JOIN postings p ON p.id = a.posting_id
        """
    )
    return {r[0]: (Match(*r[:6]), Application(*r[6:])) for r in rows}


def set_applied(conn: psycopg.Connection, posting_id: int, applied: bool, term: str) -> None:
    if term not in TERMS:
        raise ValueError(f"unknown term {term!r}")
    if not applied:
        conn.execute("DELETE FROM applications WHERE posting_id = %s", (posting_id,))
        return
    # Changing the term later keeps the date you first ticked it.
    conn.execute(
        "INSERT INTO applications (posting_id, term) VALUES (%s, %s) "
        "ON CONFLICT (posting_id) DO UPDATE SET term = EXCLUDED.term",
        (posting_id, term),
    )


PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Internships</title>
<style>
  :root { color-scheme: light dark; }
  body { font: 15px/1.4 system-ui, sans-serif; margin: 24px auto; max-width: 1100px; padding: 0 16px; }
  h1 { font-size: 22px; margin: 0 0 4px; }
  p { margin: 0 0 8px; opacity: .75; }
  .filters { display: flex; gap: 8px; flex-wrap: wrap; position: sticky; top: 0; background: Canvas; padding: 8px 0; }
  input, select { font: inherit; padding: 5px 8px; }
  input[type=search] { flex: 1; min-width: 220px; }
  input[type=checkbox] { width: 18px; height: 18px; }
  table { border-collapse: collapse; width: 100%; }
  th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid #8884; vertical-align: top; }
  tr.done td:not(.mark) { opacity: .5; }
  .nowrap { white-space: nowrap; }
</style></head><body>
<h1><span id="count">0</span> internships shown</h1>
<p><span id="done">0</span> applied</p>
<div class="filters">
  <input type="search" id="q" placeholder="Search title or location, e.g. software new york" aria-label="Search">
  <select id="company" aria-label="Company"><option value="">All companies</option>__OPTIONS__</select>
  <select id="view" aria-label="Show">
    <option value="todo">Not applied yet</option>
    <option value="done">Applied</option>
    <option value="all">Everything</option>
  </select>
</div>
<table><thead><tr><th>Applied</th><th>Term</th><th>Added</th><th>Company</th><th>Role</th><th>Location</th></tr></thead>
<tbody>__ROWS__</tbody></table>
<script>
  const q = document.getElementById('q'), company = document.getElementById('company'), view = document.getElementById('view');
  const rows = [...document.querySelectorAll('tbody tr')];
  function apply() {
    const words = q.value.toLowerCase().split(/\\s+/).filter(Boolean);
    let shown = 0, done = 0;
    for (const row of rows) {
      const applied = row.querySelector('input').checked;
      const text = row.dataset.text;
      const ok = words.every(w => text.includes(w))
        && (!company.value || row.dataset.company === company.value)
        && (view.value === 'all' || (view.value === 'done') === applied);
      row.hidden = !ok;
      row.classList.toggle('done', applied);
      shown += ok;
      done += applied;
    }
    document.getElementById('count').textContent = shown;
    document.getElementById('done').textContent = done;
  }
  async function save(row, changed) {
    const box = row.querySelector('input'), term = row.querySelector('select');
    if (changed === term && !box.checked) return;
    try {
      const reply = await fetch('/applied', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({id: Number(row.dataset.id), applied: box.checked, term: term.value}),
      });
      if (!reply.ok) throw new Error(reply.status);
    } catch (error) {
      alert('Not saved. Is the page program still running? Reload and try again.');
      location.reload();
      return;
    }
    apply();
  }
  for (const row of rows) {
    row.addEventListener('change', event => save(row, event.target));
  }
  q.addEventListener('input', apply);
  company.addEventListener('change', apply);
  view.addEventListener('change', apply);
  apply();
</script></body></html>
"""


def render(matches: list[Match], applied: dict[int, tuple[Match, Application]] | None = None) -> str:
    """Titles and links come from outside job boards, so everything is escaped."""
    applied = applied or {}
    shown = {m.id: m for m in matches}
    for posting_id, (match, _) in applied.items():
        shown.setdefault(posting_id, match)  # keep applied roles after they close

    rows = []
    for m in shown.values():
        application = applied.get(m.id, (None, None))[1]
        title = escape(m.title)
        if m.url.startswith(("https://", "http://")):
            title = f'<a href="{escape(m.url)}" target="_blank" rel="noopener noreferrer">{title}</a>'
        if application and application.closed:
            title += " (closed)"
        term = application.term if application else guess_term(m.title)
        choices = "".join(f"<option{' selected' if t == term else ''}>{t}</option>" for t in TERMS)
        checked = " checked" if application else ""
        when = f"<br><small>{application.applied_at.astimezone():%b %d}</small>" if application else ""
        location = m.location or "-"
        searchable = f"{m.company} {m.title} {location}".lower()
        rows.append(
            f'<tr data-id="{m.id}" data-company="{escape(m.company)}" data-text="{escape(searchable)}">'
            f'<td class="mark"><input type="checkbox" autocomplete="off" aria-label="Applied"{checked}>{when}</td>'
            f'<td><select autocomplete="off" aria-label="Term">{choices}</select></td>'
            f'<td class="nowrap">{m.first_seen.astimezone():%b %d}</td>'
            f"<td>{escape(m.company)}</td><td>{title}</td><td>{escape(location)}</td></tr>"
        )
    options = "".join(
        f'<option value="{escape(c)}">{escape(c)}</option>'
        for c in sorted({m.company for m in shown.values()}, key=str.lower)
    )
    page = PAGE
    for marker, value in (("__OPTIONS__", options), ("__ROWS__", "".join(rows))):  # rows last
        page = page.replace(marker, value)
    return page


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        pass  # pythonw has no console to write to

    def _local(self) -> bool:
        """Refuse requests that reached us under another name (DNS rebinding)."""
        port = self.server.server_address[1]
        return self.headers.get("Host") in (f"localhost:{port}", f"127.0.0.1:{port}")

    def _reply(self, status: int, body: bytes = b"", content_type: str = "text/plain; charset=utf-8") -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if not self._local():
            return self._reply(403)
        if self.path.split("?")[0] != "/":
            return self._reply(404)
        try:
            with db.connect() as conn:
                page = render(open_matches(conn, load_profile()), applications(conn))
        except Exception:
            logging.exception("could not build the page")
            return self._reply(500, b"Could not read the database. Start Docker Desktop, then reload.")
        self._reply(200, page.encode("utf-8"), "text/html; charset=utf-8")

    def do_POST(self) -> None:
        # Another website can send a form here, but not JSON: that needs a permission we never give.
        if not self._local() or self.headers.get("Content-Type") != "application/json":
            return self._reply(403)
        if self.path != "/applied":
            return self._reply(404)
        try:
            data = json.loads(self.rfile.read(min(int(self.headers["Content-Length"]), 1000)))
            with db.connect() as conn:
                set_applied(conn, int(data["id"]), data["applied"] is True, data["term"])
        except (ValueError, KeyError, TypeError, psycopg.errors.ForeignKeyViolation):
            return self._reply(400)
        except Exception:
            logging.exception("could not save")
            return self._reply(500)
        self._reply(204)


class Server(ThreadingHTTPServer):
    allow_reuse_address = sys.platform != "win32"  # on Windows it lets two servers share a port


def already_running(port: int) -> bool:
    with socket.socket() as probe:
        probe.settimeout(1)
        return probe.connect_ex(("127.0.0.1", port)) == 0


def start_container(name: str) -> None:
    try:
        subprocess.run(
            ["docker", "start", name], capture_output=True, timeout=60,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired):
        logging.warning("could not start container %s", name)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--open", action="store_true", help="open the page in the browser")
    parser.add_argument("--start-container", metavar="NAME", help="`docker start NAME` first")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")

    url = f"http://localhost:{args.port}"
    if args.start_container:
        start_container(args.start_container)
    if already_running(args.port):
        if args.open:
            webbrowser.open(url)
        return 0
    try:
        with db.connect() as conn:
            db.migrate(conn)
    except psycopg.OperationalError:
        logging.warning("database not reachable yet; the page will say so")

    with Server(("127.0.0.1", args.port), Handler) as server:
        logging.info("serving %s", url)
        if args.open:
            webbrowser.open(url)  # the socket is already listening, so the request waits for us
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
