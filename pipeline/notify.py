from __future__ import annotations

import os
import smtplib
import ssl
from dataclasses import dataclass, field
from email.message import EmailMessage

import httpx

from .client import USER_AGENT


class NotifyError(RuntimeError):
    pass


def send_discord(webhook_url: str, content: str, timeout: float = 15.0) -> None:
    """POST one message to a Discord webhook. Raises NotifyError on any failure.

    The webhook URL is a secret (anyone holding it can post to the channel). httpx puts the
    URL in its exception messages, and job errors are stored in the database and logs, so we
    re-raise with the URL stripped out.
    """
    try:
        resp = httpx.post(
            webhook_url,
            json={"content": content},
            headers={"User-Agent": USER_AGENT},
            timeout=timeout,
        )
    except httpx.HTTPError as exc:
        raise NotifyError(f"discord webhook request failed: {type(exc).__name__}") from None
    if resp.status_code >= 300:
        raise NotifyError(f"discord webhook returned HTTP {resp.status_code}")


@dataclass(frozen=True)
class EmailSettings:
    sender: str
    password: str = field(repr=False)  # never let it show up in a log
    to: str = ""
    host: str = "smtp.gmail.com"
    port: int = 465


def email_settings() -> EmailSettings | None:
    """From the environment (or .env). None unless both the address and the password are set."""
    sender = os.environ.get("ALERT_EMAIL_FROM", "").strip()
    # Google shows app passwords in groups of four; the spaces are not part of it.
    password = os.environ.get("ALERT_EMAIL_PASSWORD", "").replace(" ", "")
    if not sender or not password:
        return None
    return EmailSettings(
        sender=sender,
        password=password,
        to=os.environ.get("ALERT_EMAIL_TO", "").strip() or sender,
        host=os.environ.get("SMTP_HOST", "").strip() or "smtp.gmail.com",
        port=int(os.environ.get("SMTP_PORT", "").strip() or 465),
    )


def send_email(settings: EmailSettings, content: str, timeout: float = 30.0) -> None:
    """Send one plain-text email over TLS. The first line is the subject. Raises NotifyError."""
    content = content.replace("**", "")  # Discord's bold markers
    message = EmailMessage()
    message["Subject"] = content.splitlines()[0]
    message["From"] = settings.sender
    message["To"] = settings.to
    message.set_content(content)
    try:
        context = ssl.create_default_context()
        with smtplib.SMTP_SSL(settings.host, settings.port, timeout=timeout, context=context) as server:
            server.login(settings.sender, settings.password)
            server.send_message(message)
    except (smtplib.SMTPException, OSError) as exc:
        # Job errors are stored in the database, so only the kind of failure is kept.
        raise NotifyError(f"email failed: {type(exc).__name__}") from None


def main() -> int:
    """python -m pipeline.notify: send one test email, to check the settings in .env."""
    from .env import load_env

    load_env()
    settings = email_settings()
    if settings is None:
        print("Set ALERT_EMAIL_FROM and ALERT_EMAIL_PASSWORD in .env first.")
        return 1
    try:
        send_email(settings, "Internship pipeline test\nIf you can read this, email alerts work.")
    except NotifyError as exc:
        print(exc)
        return 1
    print(f"Sent a test email to {settings.to}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
