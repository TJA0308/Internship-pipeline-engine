from __future__ import annotations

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
