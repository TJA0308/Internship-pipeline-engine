from __future__ import annotations

import smtplib

import pytest

from pipeline import notify


class FakeSMTP:
    sent: list = []
    fail = False

    def __init__(self, host, port, **_):
        self.where = (host, port)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def login(self, user, password):
        if FakeSMTP.fail:
            raise smtplib.SMTPAuthenticationError(535, password.encode())

    def send_message(self, message):
        FakeSMTP.sent.append((self.where, message))


@pytest.fixture(autouse=True)
def fake_smtp(monkeypatch):
    for name in ("ALERT_EMAIL_FROM", "ALERT_EMAIL_PASSWORD", "ALERT_EMAIL_TO", "SMTP_HOST", "SMTP_PORT"):
        monkeypatch.delenv(name, raising=False)
    FakeSMTP.sent, FakeSMTP.fail = [], False
    monkeypatch.setattr(notify.smtplib, "SMTP_SSL", FakeSMTP)


def configure(monkeypatch):
    monkeypatch.setenv("ALERT_EMAIL_FROM", "me@example.com")
    monkeypatch.setenv("ALERT_EMAIL_PASSWORD", "abcd efgh ijkl mnop")


def test_needs_both_address_and_password(monkeypatch):
    assert notify.email_settings() is None
    monkeypatch.setenv("ALERT_EMAIL_FROM", "me@example.com")
    assert notify.email_settings() is None


def test_defaults_and_password_is_not_printed(monkeypatch):
    configure(monkeypatch)
    settings = notify.email_settings()
    assert (settings.to, settings.password) == ("me@example.com", "abcdefghijklmnop")
    assert "abcd" not in repr(settings)


def test_first_line_becomes_the_subject(monkeypatch):
    configure(monkeypatch)
    notify.send_email(notify.email_settings(), "**2 new tech internships**\n- **Acme**: Intern")
    (where, message), = FakeSMTP.sent
    assert where == ("smtp.gmail.com", 465)
    assert message["Subject"] == "2 new tech internships"
    assert "- Acme: Intern" in message.get_content()


def test_failure_never_carries_the_password(monkeypatch):
    configure(monkeypatch)
    FakeSMTP.fail = True
    with pytest.raises(notify.NotifyError) as error:
        notify.send_email(notify.email_settings(), "hi")
    assert "abcd" not in str(error.value) and error.value.__cause__ is None
