"""Telegram notifier: HTML-escaped, length-validated after escaping, token-redacting."""
import hashlib
import html
import logging
import os
import re
import time
from urllib.parse import urlencode

import requests

MAX_LEN = 3800
MAX_ATTEMPTS = 3
DEFAULT_MOBILE_STUDIO_URL = "https://arunodhay-pk.github.io/project-74-studio/"
log = logging.getLogger("project74.telegram")

_TOKEN_RE = re.compile(r"bot\d{3,}:[A-Za-z0-9_-]{10,}")
_AUTH_RE = re.compile(r"(?i)(authorization|x-telegram-bot-api-secret-token|x-goog-api-key|api_key)\s*[:=]\s*(?:bearer\s+|basic\s+)?[^\s&]+")


def redact(text, token=None):
    s = str(text)
    if token:
        s = s.replace(token, "[REDACTED]")
    s = _TOKEN_RE.sub("bot[REDACTED]", s)
    return _AUTH_RE.sub(r"\1: [REDACTED]", s)


def _trunc(s, n):
    s = re.sub(r"\s+", " ", str(s or "")).strip()
    return s if len(s) <= n else s[: max(0, n - 1)] + "…"


def _esc(s):
    return html.escape(s, quote=True)


def _studio_link(payload):
    base = (os.environ.get("MOBILE_STUDIO_URL") or payload.get("mobile_studio_url") or DEFAULT_MOBILE_STUDIO_URL).strip()
    if not base:
        return None
    sep = "&" if "?" in base else "?"
    full = f"{base}{sep}{urlencode({'key': payload['canonical_key']})}"
    return f'<a href="{_esc(full)}">Open Prep Studio</a>'


def format_message(payload, first_seen=None):
    """Build the HTML alert. Untrusted fields are truncated, then escaped; final length validated post-escape."""
    cls = payload.get("classification")
    header = "<b>[REVIEW NEEDED]</b>" if cls != "alert" else "<b>New role</b>"
    req = payload.get("requisition_id") or hashlib.sha256(payload["canonical_key"].encode("utf-8")).hexdigest()[:8]
    link_status = payload.get("link_status")
    if link_status == "LINK_UNSAFE":
        link_line = "Careers page: " + _esc(_trunc(payload.get("verified_careers_url"), 300))
    else:
        url = payload.get("apply_url") or payload.get("verified_careers_url")
        suffix = "" if link_status == "LINK_VERIFIED" else " (unverified link)"
        link_line = "Apply: " + _esc(_trunc(url, 300)) + suffix
    for t_title, t_co, t_loc, t_reason in ((200, 100, 120, 300), (100, 60, 60, 120), (50, 30, 30, 40), (20, 20, 20, 0)):
        lines = [
            header,
            f"<b>{_esc(_trunc(payload.get('title'), t_title))}</b>",
            f"Company: {_esc(_trunc(payload.get('company_name'), t_co))}",
            f"Location: {_esc(_trunc(payload.get('location'), t_loc))}",
        ]
        if payload.get("company_intel_line"):
            lines.append(_esc(_trunc(payload["company_intel_line"], 140)))
        if payload.get("ai_score") is not None:
            sc_val = float(payload["ai_score"])
            tier_tag = " [HIGH PRIORITY]" if sc_val >= 85 else (" [BORDERLINE]" if 75 <= sc_val < 77 else "")
            lines.append(f"Fit Score: <b>{sc_val:.0f}/100</b>{tier_tag}")
            matched = payload.get("matched_skills") or []
            gaps = payload.get("skill_gaps") or []
            if t_reason and matched:
                lines.append("Matched: " + _esc(_trunc(", ".join(matched[:3]), t_reason)))
            if t_reason and gaps:
                lines.append("Gaps: " + _esc(_trunc(", ".join(gaps[:4]), t_reason)))
        if payload.get("source_posted_date"):
            lines.append("Posted: " + _esc(str(payload["source_posted_date"])))
        if t_reason and payload.get("reasons"):
            lines.append("Why review: " + _esc(_trunc("; ".join(payload["reasons"]), t_reason)))
        lines.append(link_line)
        if payload.get("ai_score") is not None and float(payload["ai_score"]) >= 75:
            studio = _studio_link(payload)
            if studio:
                lines.append(studio)
        lines += [
            f"Event: <code>{_esc(str(payload['event_id'])[:16])}</code>",
            f"Req ID: {_esc(_trunc(req, 60))}",
            f"First Seen: {_esc(str(first_seen or 'n/a'))}",
        ]
        msg = "\n".join(lines)
        if len(msg) <= MAX_LEN:
            return msg
    raise ValueError("message exceeds limit after escaping")


def send_message(token, chat_id, text, session=None, sleep=time.sleep):
    """Returns (ok, detail). Up to 3 attempts; honors retry_after on 429; never logs token."""
    s = session or requests
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    detail = "unknown"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = s.post(url, json=body, timeout=15)
        except (requests.Timeout, requests.ConnectionError) as exc:
            detail = f"network error {type(exc).__name__}"
            log.warning("telegram attempt %d: %s", attempt, redact(detail, token))
            sleep(min(2 ** attempt, 10))
            continue
        if r.status_code == 200:
            return True, "ok"
        if r.status_code == 429:
            try:
                wait = float(((r.json() or {}).get("parameters") or {}).get("retry_after", 2))
            except (ValueError, AttributeError):
                wait = 2
            detail = "http 429"
            log.warning("telegram attempt %d: 429 retry_after=%s", attempt, wait)
            sleep(min(wait, 60))
            continue
        if r.status_code >= 500:
            detail = f"http {r.status_code}"
            log.warning("telegram attempt %d: %s", attempt, detail)
            sleep(min(2 ** attempt, 10))
            continue
        detail = f"http {r.status_code}"
        log.error("telegram permanent failure: %s", detail)
        return False, detail  # 4xx other than 429: do not hammer
    return False, detail
