"""Normalization, fingerprinting and the deterministic gates (Stage A, schema 1.0).

Gates:
  1. Dedup / supersede  -> implemented in state_manager.upsert_record (uses dedup_action here)
  2. Role relevance     -> gate_role
  3. Freshness          -> gate_freshness
  4. Location vs auth   -> gate_location
  5. Link / SSRF        -> verify_link
"""
import hashlib
import ipaddress
import json
import re
import socket
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode, urljoin

SCHEMA_VERSION = "1.0"
MAX_HOPS = 5

LINK_VERIFIED = "LINK_VERIFIED"
LINK_UNVERIFIED = "LINK_UNVERIFIED"
LINK_UNSAFE = "LINK_UNSAFE"
LOCATION_INDIA = "LOCATION_INDIA"
REVIEW_NEEDED = "[REVIEW NEEDED]"

CLS_ALERT = "alert"
CLS_REVIEW = "review_needed"
CLS_EXCL_ROLE = "excluded_role"
CLS_EXCL_NON_INDIA = "excluded_non_india"
CLS_EXCL_REGION = "excluded_region"
CLS_EXCL_STALE = "excluded_stale"
CLS_EXCL_SENIORITY = "excluded_seniority"
CLS_CLOSED = "closed"


# ---------------------------------------------------------------- text helpers
def norm_text(s):
    if s is None:
        return ""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", str(s))).strip()


def _norm_obj(o):
    if isinstance(o, str):
        return norm_text(o)
    if isinstance(o, dict):
        return {norm_text(k): _norm_obj(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_norm_obj(v) for v in o]
    return o


def canonical_json(obj):
    return json.dumps(_norm_obj(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_hex(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- URLs / keys
def canonical_url(url, rules):
    """Lowercase scheme and host ONLY; keep path case; drop fragment and verified tracking params only."""
    if not url:
        return ""
    sp = urlsplit(url.strip())
    exact = {p.lower() for p in rules.get("tracking_param_exact", [])}
    prefixes = tuple(p.lower() for p in rules.get("tracking_param_prefixes", []))
    pairs = [(k, v) for k, v in parse_qsl(sp.query, keep_blank_values=True)
             if k.lower() not in exact and not (prefixes and k.lower().startswith(prefixes))]
    netloc = sp.netloc
    if "@" in netloc:
        userinfo, hostport = netloc.rsplit("@", 1)
        netloc = userinfo + "@" + hostport.lower()
    else:
        netloc = netloc.lower()
    return urlunsplit((sp.scheme.lower(), netloc, sp.path, urlencode(pairs), ""))


def canonical_key(company_slug, requisition_id, canon_url):
    rid = norm_text(requisition_id)
    return f"{company_slug}::{rid}" if rid else f"{company_slug}::{canon_url}"


def compute_fingerprint(fields):
    keys = ("canonical_apply_url", "title", "structured_location", "work_mode",
            "work_auth_evidence", "source_posted_date", "status", "jd_sha256")
    payload = {k: fields.get(k) for k in keys}
    return sha256_hex(canonical_json(payload))


def compute_event_id(key, fingerprint):
    return sha256_hex(f"{key}:{fingerprint}")[:16]


# ---------------------------------------------------------------- dates
def parse_date(raw, now, freshness_days=21):
    """Returns (iso_date|None, status) with status in confirmed|confirmed_stale|missing|invalid|future."""
    if raw is None or norm_text(raw) == "":
        return None, "missing"
    s = norm_text(raw)
    m = re.search(r"(?i)\b(\d+)\+?\s+days?\s+ago\b", s)
    if m:
        if int(m.group(1)) > freshness_days:
            return None, "confirmed_stale"
        return None, "invalid"
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
            d = datetime.strptime(s, "%Y-%m-%d").date()
        else:
            d = datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        return None, "invalid"
    if d > (now + timedelta(days=1)).date():
        return d.isoformat(), "future"
    return d.isoformat(), "confirmed"


# ---------------------------------------------------------------- gate 2: role
def gate_role(title, rules):
    t = norm_text(title).lower()
    return any(re.search(p, t) for p in rules["target_role_patterns"])


# ---------------------------------------------------------------- gate 3: freshness
def gate_freshness(iso_date, date_status, date_type, rules, now):
    """Returns 'fresh' | 'stale' | 'review'. 21-day cap applies ONLY to confirmed posted_date."""
    if date_type == "posted_date" and date_status == "confirmed_stale":
        return "stale"
    if date_type != "posted_date" or date_status != "confirmed":
        return "review"
    age = (now.date() - datetime.strptime(iso_date, "%Y-%m-%d").date()).days
    return "fresh" if age <= rules.get("freshness_days", 21) else "stale"


# ---------------------------------------------------------------- gate 4: location vs work-auth
def _word(term, text):
    return re.search(r"(?<![a-z])" + re.escape(term) + r"(?![a-z])", text) is not None


def gate_location(location_text, country, rules):
    """Returns 'india' | 'out_of_region' | 'non_india' | 'unknown'.

    'india' = South-India hub OR explicit India-Remote, and only with India country context
    (country field or the word 'India'). A bare city is never enough. Work authorization is separate."""
    c = norm_text(country).lower()
    t = norm_text(location_text).lower()
    india_tokens = set(rules["india_country_tokens"])
    if c and c not in india_tokens:
        return "non_india"
    in_india = bool(c) or _word("india", t)
    if not in_india:
        if any(_word(x, t) for x in rules.get("non_india_tokens", [])):
            return "non_india"
        return "unknown"
    south = any(_word(x, t) for x in rules["india_south_cities"])
    other = any(_word(x, t) for x in rules["india_other_cities"])
    remote = any(_word(x, t) for x in rules["work_mode_terms"]["remote"])
    if south:
        return "india"
    if remote and not other:
        return "india"           # explicit India-Remote
    if other:
        return "out_of_region"
    return "unknown"             # India with no recognizable city / not explicitly remote


def detect_work_mode(text, rules):
    t = norm_text(text).lower()
    for mode, terms in rules["work_mode_terms"].items():
        if any(_word(x, t) for x in terms):
            return mode
    return "unspecified"


def detect_work_auth(description, rules):
    d = norm_text(description).lower()
    return sorted(p for p in rules["work_auth_conflict_phrases"] if p in d)


_EXP_PATTERNS = (
    re.compile(r"(?i)\b(?:minimum|min\.?|at\s+least)\s+(?:of\s+)?(\d+(?:\.\d+)?)\+?\s*(?:year|yr)\(?s?\)?(?:\s+of)?(?:\s+[a-z]+){0,3}\s+(?:experience|exp)\b"),
    re.compile(r"(?i)\b(\d+(?:\.\d+)?)\s*(?:-|–|—|to)\s*\d+(?:\.\d+)?\s*(?:year|yr)\(?s?\)?(?:\s+of)?(?:\s+[a-z]+){0,3}\s+(?:experience|exp)\b"),
    re.compile(r"(?i)\b(\d+(?:\.\d+)?)\s*\+\s*(?:year|yr)\(?s?\)?(?:\s+of)?(?:\s+[a-z]+){0,3}\s+(?:experience|exp)?\b"),
    re.compile(r"(?i)\b(?:experience|exp)\s*(?:required|of|:)?\s*(?:minimum|min\.?|at\s+least)?\s*(\d+(?:\.\d+)?)\+?\s*(?:year|yr)\(?s?\)?"),
    re.compile(r"(?i)(?<![-–—\d.])(?<!\bto\s)\b(\d+(?:\.\d+)?)\s*(?:year|yr)\(?s?\)?\s+of(?:\s+[a-z]+){0,3}\s+(?:experience|exp)\b"),
)


def classify_score_tier(score):
    """Map numeric AI score (0-100) to (score_tier, alert_status, should_notify).

    Tiers:
      85-100: priority_85_plus   -> shortlisted + Telegram alert (highest priority)
      77-84 : standard_77_84     -> shortlisted + Telegram alert (standard prep)
      75-76 : borderline_75_76   -> shortlisted + Telegram alert (borderline)
      65-74 : manual_review_65_74 -> manual_review (Prep Studio tab, no Telegram)
      <65   : excluded_below_65  -> below_threshold (minimal dedup record only)
    """
    if score is None:
        return None, "pending_score", False
    s = float(score)
    if s >= 85:
        return "priority_85_plus", "shortlisted", True
    if s >= 77:
        return "standard_77_84", "shortlisted", True
    if s >= 75:
        return "borderline_75_76", "shortlisted", True
    if s >= 65:
        return "manual_review_65_74", "manual_review", False
    return "excluded_below_65", "below_threshold", False


_SENIOR_EXEC_TITLE_RE = re.compile(
    r"(?i)\b(?:vp|vice\s+president|director|principal|head|chief|staff|architect|senior\s+manager|avp|svp|evp)\b"
)
_TYPO_CANDIDATES = frozenset({13, 14, 15, 24, 25, 35, 36, 45})
_SALARY_RE = re.compile(
    r"(?i)(?:(?:₹|rs\.?|inr)\s*\d[\d,]*(?:\.\d+)?(?:\s*(?:-|–|to)\s*(?:₹|rs\.?|inr)?\s*\d[\d,]*(?:\.\d+)?)?\s*(?:lpa|lakhs?|lacs?|per\s+annum|p\.a\.|/yr|/year|k|/month)?|"
    r"\b\d+(?:\.\d+)?\s*(?:-|–|to)\s*\d+(?:\.\d+)?\s*(?:lpa|lakhs?\s*p\.a\.|lakhs?\s*per\s+annum)\b)"
)
_EXP_TEXT_RE = re.compile(
    r"(?i)\b(?:minimum\s+|min\.?\s+|at\s+least\s+)?\d+(?:\.\d+)?(?:\s*(?:-|–|—|to)\s*\d+(?:\.\d+)?|\s*\+)?\s*(?:year|yr)\(?s?\)?"
)


def detect_experience_typo(title, min_exp_years):
    """Detect likely missing-hyphen two-digit experience typos (e.g. 25 -> 2-5, 15 -> 1-5)
    on non-executive titles so they are NOT auto-rejected and instead badged for review.
    """
    if min_exp_years is None:
        return False, None
    if _SENIOR_EXEC_TITLE_RE.search(norm_text(title)):
        return False, None
    try:
        n = int(min_exp_years)
    except (TypeError, ValueError):
        return False, None
    if float(n) != float(min_exp_years) or n not in _TYPO_CANDIDATES:
        return False, None
    x, y = n // 10, n % 10
    if x < y <= 6:
        return True, f"Listed '{n} yrs' — possible typo for {x}–{y} yrs"
    return False, None


def extract_experience_text(title, description):
    blob = f"{norm_text(title)} {norm_text(description)}"
    m = _EXP_TEXT_RE.search(blob)
    return m.group(0).strip()[:60] if m else None


def extract_salary_text(raw_salary, description):
    """Return exact disclosed salary string from feed or JD; None if undisclosed (never invent)."""
    if raw_salary and norm_text(raw_salary):
        return norm_text(raw_salary)[:80]
    m = _SALARY_RE.search(norm_text(description))
    return m.group(0).strip()[:80] if m else None


def extract_min_experience_years(title, description):
    """Deterministically extract minimum required years of experience from title/JD, or None."""
    blob = f"{norm_text(title)} {norm_text(description)}"
    found = []
    for pat in _EXP_PATTERNS:
        for m in pat.finditer(blob):
            try:
                val = float(m.group(1))
            except ValueError:
                continue
            if 0 < val <= 30:
                found.append(val)
    return max(found) if found else None


# ---------------------------------------------------------------- normalize
def normalize_job(raw, emp, rules, now):
    cu = canonical_url(raw.get("apply_url"), rules)
    key = canonical_key(emp["company_slug"], raw.get("requisition_id"), cu)
    iso, dstatus = parse_date(raw.get("posted_date_raw"), now, rules.get("freshness_days", 21))
    dtype = emp.get("date_field_type")
    stored_date = iso if dtype == "posted_date" and dstatus in ("confirmed", "future") else None
    desc = norm_text(raw.get("description"))
    loc = {"text": norm_text(raw.get("location_text")), "country": norm_text(raw.get("country")) or None}
    rec = {
        "schema_version": SCHEMA_VERSION,
        "canonical_key": key,
        "company_slug": emp["company_slug"],
        "company_name": emp.get("name", emp["company_slug"]),
        "verified_careers_url": emp.get("verified_careers_url"),
        "host_allowlist": list(emp.get("host_allowlist", [])),
        "requisition_id": norm_text(raw.get("requisition_id")) or None,
        "title": norm_text(raw.get("title")),
        "canonical_apply_url": cu,
        "structured_location": loc,
        "work_mode": detect_work_mode(f"{loc['text']} {raw.get('title', '')} {desc[:1500]}", rules),
        "work_auth_evidence": detect_work_auth(desc, rules),
        "source_posted_date": stored_date,
        "date_status": dstatus if dtype == "posted_date" else ("missing" if dstatus == "missing" else "ambiguous"),
        "date_field_type": dtype,
        "status": raw.get("status", "open"),
        "jd_sha256": sha256_hex(desc),
        "description": desc,
        "min_experience_years": extract_min_experience_years(raw.get("title"), desc),
        "salary_text": extract_salary_text(raw.get("salary_text"), desc),
        "experience_text": norm_text(raw.get("experience_text")) or extract_experience_text(raw.get("title"), desc),
        "experience_typo_suspect": 0,
        "experience_typo_note": None,
        "detail_verified": bool(raw.get("detail_verified")),
    }
    rec["fingerprint"] = compute_fingerprint(rec)
    rec["event_id"] = compute_event_id(key, rec["fingerprint"])
    return rec


def classify(rec, rules, now, max_min_experience_years=None):
    """Gates 2-4 + deterministic seniority filter (no network). Sets classification, reasons, location_gate."""
    reasons = []
    if rec["status"] == "closed":
        rec.update(classification=CLS_CLOSED, reasons=["closed"], location_gate="n/a")
        return rec
    loc = gate_location(rec["structured_location"]["text"], rec["structured_location"]["country"], rules)
    rec["location_gate"] = loc
    if not gate_role(rec["title"], rules):
        rec.update(classification=CLS_EXCL_ROLE, reasons=["role not relevant"])
        return rec
    if loc == "non_india":
        rec.update(classification=CLS_EXCL_NON_INDIA, reasons=["excluded_non_india"])
        return rec
    if loc == "out_of_region":
        rec.update(classification=CLS_EXCL_REGION, reasons=["India but outside South India / not India-Remote"])
        return rec
    fresh = gate_freshness(rec["source_posted_date"], rec["date_status"], rec["date_field_type"], rules, now)
    if fresh == "stale":
        rec.update(classification=CLS_EXCL_STALE, reasons=["older than freshness cap"])
        return rec
    if max_min_experience_years is None:
        max_min_experience_years = rules.get("max_acceptable_min_experience_years")
    min_exp = rec.get("min_experience_years")
    if max_min_experience_years is not None and min_exp is not None and min_exp > float(max_min_experience_years):
        is_typo, typo_note = detect_experience_typo(rec.get("title"), min_exp)
        if is_typo:
            rec["experience_typo_suspect"] = 1
            rec["experience_typo_note"] = typo_note
        else:
            rec.update(
                classification=CLS_EXCL_SENIORITY,
                reasons=[f"minimum experience {min_exp:g} yrs exceeds cap {float(max_min_experience_years):g} yrs"],
            )
            return rec
    review = False
    if loc == "unknown":
        review = True
        reasons.append("location unknown/ambiguous")
    if fresh == "review":
        review = True
        reasons.append(f"date not confirmed ({rec['date_status']})")
    if rec["work_auth_evidence"]:
        review = True
        reasons.append("work-auth conflict phrase: " + "; ".join(rec["work_auth_evidence"]))
    rec["classification"] = CLS_REVIEW if review else CLS_ALERT
    rec["reasons"] = reasons
    return rec


def apply_link_result(rec, link_status, detail=None):
    rec["link_status"] = link_status
    if rec["classification"] == CLS_ALERT and link_status != LINK_VERIFIED:
        rec["classification"] = CLS_REVIEW
        reason = f"link {link_status} ({detail})" if detail else f"link {link_status}"
        rec["reasons"] = rec["reasons"] + [reason]
    return rec


def is_excluded(classification):
    return classification.startswith("excluded_")


# ---------------------------------------------------------------- gate 5: link verification
def _ip_is_bad(ip_str):
    ip = ipaddress.ip_address(ip_str)
    return (ip.is_loopback or ip.is_private or ip.is_link_local or ip.is_reserved
            or ip.is_multicast or ip.is_unspecified)


def default_resolver(host):
    return sorted({ai[4][0] for ai in socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)})


def default_fetch(url, pinned_ip, host):
    """GET pinned to a pre-validated IP (TLS SNI + cert hostname = original host). No redirects."""
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.poolmanager import PoolManager

    class Pinned(HTTPAdapter):
        def init_poolmanager(self, connections, maxsize, block=False, **kw):
            self.poolmanager = PoolManager(num_pools=connections, maxsize=maxsize, block=block,
                                           assert_hostname=host, server_hostname=host)

    sp = urlsplit(url)
    pinned = urlunsplit(("https", f"[{pinned_ip}]" if ":" in pinned_ip else pinned_ip, sp.path or "/", sp.query, ""))
    s = requests.Session()
    s.mount("https://", Pinned())
    r = s.get(pinned, headers={"Host": host, "User-Agent": "Project74-Pilot/3.8"},
              allow_redirects=False, timeout=15, stream=False)
    return r.status_code, dict(r.headers), r.text[:200000]


def verify_link(url, host_allowlist, rules, fetch=None, resolve=None, max_hops=MAX_HOPS,
                detail_verified=False, sleep=time.sleep):
    """Hop-by-hop verification. Returns (status, detail). Never follows redirects automatically."""
    fetch = fetch or default_fetch
    resolve = resolve or default_resolver
    allow = {h.lower() for h in host_allowlist}
    current = url
    for hop in range(max_hops + 1):
        sp = urlsplit(current or "")
        if sp.scheme.lower() != "https":
            return LINK_UNSAFE, f"non-https scheme at hop {hop}"
        host = (sp.hostname or "").lower()
        if sp.username or sp.password:
            return LINK_UNSAFE, "userinfo in URL"
        if host not in allow:
            return LINK_UNSAFE, f"host not in allowlist: {host}"
        try:
            ips = resolve(host)
        except Exception:
            return LINK_UNVERIFIED, "dns failure"
        if not ips:
            return LINK_UNVERIFIED, "dns empty"
        for ip in ips:
            try:
                if _ip_is_bad(ip):
                    return LINK_UNSAFE, f"blocked IP at hop {hop}"
            except ValueError:
                return LINK_UNSAFE, "unparseable IP"
        if detail_verified and hop == 0:
            return LINK_VERIFIED, "detail_api_verified"
        status, headers, body, err = None, None, None, None
        for attempt in range(2):
            try:
                status, headers, body = fetch(current, ips[0], host)
                err = None
            except Exception as exc:
                err = f"fetch error {type(exc).__name__}"
                if attempt == 0:
                    sleep(3)
                    continue
                return LINK_UNVERIFIED, err
            if status == 429 and attempt == 0:
                sleep(3)
                continue
            break
        if status in (301, 302, 303, 307, 308):
            loc = {k.lower(): v for k, v in (headers or {}).items()}.get("location")
            if not loc:
                return LINK_UNVERIFIED, "redirect without location"
            if hop >= max_hops:
                return LINK_UNVERIFIED, "too many redirects"
            current = urljoin(current, loc)
            continue
        if status in (404, 410):
            return LINK_UNVERIFIED, f"http {status}"
        if status != 200:
            return LINK_UNVERIFIED, f"http {status}"
        low = (body or "").lower()
        if any(p in low for p in rules.get("soft_404_phrases", [])):
            return LINK_UNVERIFIED, "soft-404"
        return LINK_VERIFIED, "ok"
    return LINK_UNVERIFIED, "too many redirects"
