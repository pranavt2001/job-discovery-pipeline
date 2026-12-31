"""Normalized job schema and provider-aware link identity."""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import unescape
from html.parser import HTMLParser
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit
import re

UTC = timezone.utc


def timestamp(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return result.astimezone(UTC) if result.tzinfo else None


def iso(value):
    return value.astimezone(UTC).isoformat(timespec="microseconds") if value else None


class DescriptionParser(HTMLParser):
    blocks = {"p", "br", "ul", "ol", "li", "div", "section", "tr", "h1", "h2", "h3",
              "h4", "h5", "h6", "blockquote", "hr", "table"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = False
        self.href = None
        self.link_start = 0

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self.hidden = True
        elif tag == "a":
            self.href = dict(attrs).get("href")
            self.link_start = len(self.parts)
        elif tag == "li":
            self.parts.append("\n• ")
        elif tag in self.blocks:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in {"script", "style"}:
            self.hidden = False
        elif tag == "a" and self.href:
            if (self.href.startswith(("https://", "http://", "/")) and
                    self.href != "".join(self.parts[self.link_start:]).strip()):
                self.parts.append(f" [{self.href}]")
            self.href = None
        elif tag in self.blocks:
            self.parts.append("\n")
        elif tag in {"td", "th"}:
            self.parts.append(" ")

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def plain_html(value):
    if not value:
        return ""
    parser = DescriptionParser()
    if "&lt;" in value and not re.search(r"<[a-zA-Z]", value):
        value = unescape(value)
    if "&lt;" in value and not re.search(r"<[a-zA-Z]", value):
        value = unescape(value)
    parser.feed(value)
    parser.close()
    return re.sub(r"\n{3,}", "\n\n", "".join(parser.parts)).strip()


def canonical_url(value):
    if not isinstance(value, str):
        return None
    try:
        url = urlsplit(value.strip())
        if (url.scheme.lower() not in {"http", "https"} or not url.hostname or
                url.username is not None or url.password is not None):
            return None
        host = url.hostname.lower()
        port = url.port
    except ValueError:
        return None
    if port and port not in {80, 443}:
        host = f"{host}:{port}"
    host = {"boards.greenhouse.io": "job-boards.greenhouse.io",
            "boards.eu.greenhouse.io": "job-boards.eu.greenhouse.io"}.get(host, host)
    path = url.path.rstrip("/") or "/"
    platform = host in {"jobs.lever.co", "jobs.eu.lever.co", "jobs.ashbyhq.com"}
    if platform:
        path = re.sub(r"/(?:apply|application)$", "", path)
    # Drop tracking, but preserve all unknown selectors and posting IDs.
    omit = {"gh_src", "lever-source", "fbclid", "gclid", "ashby_jid_source"}
    if platform or host in {"job-boards.greenhouse.io", "job-boards.eu.greenhouse.io"}:
        omit.update({"source", "ref", "referrer", "iis", "iisn"})
    query = sorted((k, v) for k, v in parse_qsl(url.query, keep_blank_values=True)
                   if not k.lower().startswith("utm_") and k.lower() not in omit)
    return urlunsplit(("https", host, path, urlencode(query), url.fragment))


def source_id_from_url(url):
    value = canonical_url(url)
    if not value:
        return None
    parts = urlsplit(value)
    segments = [unquote(part) for part in parts.path.strip("/").split("/")]
    if parts.netloc in {"job-boards.greenhouse.io", "job-boards.eu.greenhouse.io"}:
        if len(segments) >= 3 and segments[-2] == "jobs" and segments[-1].isdigit():
            return f"greenhouse:{segments[0].casefold()}:{segments[-1]}"
    if parts.netloc in {"jobs.ashbyhq.com", "jobs.lever.co", "jobs.eu.lever.co"}:
        if len(segments) >= 2 and re.fullmatch(r"[0-9a-f-]{36}", segments[1], re.I):
            provider = "ashby" if parts.netloc == "jobs.ashbyhq.com" else "lever"
            return f"{provider}:{segments[0].casefold()}:{segments[1].lower()}"
    return None


def identity_url(value):
    url = canonical_url(value)
    if url:
        parts = urlsplit(url)
        tail = parts.path.rsplit("/", 1)[-1].lower()
        if parts.query or parts.fragment or tail not in {"", "career", "careers", "jobs", "job", "search",
                                       "apply", "openings", "current-openings", "job-openings"}:
            return url
    return None


@dataclass
class Job:
    company: str
    title: str
    provider: str
    board: str
    posting_id: str
    posting_url: str
    description: str
    requisition_id: str = None
    department: str = None
    location: str = None
    secondary_locations: list = field(default_factory=list)
    work_mode: str = None
    employment_type: str = None
    salary_min: float = None
    salary_max: float = None
    currency: str = None
    compensation: dict = field(default_factory=dict)
    original_published_at: str = None
    latest_published_at: str = None
    updated_at: str = None
    first_observed_at: str = None
    last_observed_at: str = None
    timestamp_sources: dict = field(default_factory=dict)
    apply_url: str = None
    status: str = "open"
    freshness: str = None
    eligibility_flags: list = field(default_factory=list)
    exclusion_reasons: list = field(default_factory=list)
    review_reasons: list = field(default_factory=list)
    experience_evidence: list = field(default_factory=list)
    job_key: str = None

    @property
    def source_key(self):
        return f"{self.provider}:{self.board.casefold()}:{self.posting_id}"

    @property
    def urls(self):
        return {u for value in (self.posting_url, self.apply_url)
                if (u := identity_url(value))}


def add_date(job, field_name, value, source):
    normalized = iso(timestamp(value))
    if normalized:
        setattr(job, field_name, normalized)
        job.timestamp_sources[field_name] = {"source": source, "confidence": "provider"}
    elif value is not None:
        job.timestamp_sources[field_name] = {"source": source, "confidence": "invalid"}


@dataclass(frozen=True)
class PostingOption:
    """A single verified alternative in the offline review example."""

    role: str
    code: str
    edition: int
    location: str
    target: str
    duties: str
    availability: str = "open"
    applied: bool = False
    required_badge: str = ""
    cited_badge: str = ""

    def __post_init__(self):
        fields = (self.role, self.code, self.location, self.target, self.duties)
        if (not all(isinstance(v, str) and v.strip() for v in fields)
                or type(self.edition) is not int or self.edition < 1
                or self.availability not in ("open", "closed", "unknown")
                or type(self.applied) is not bool
                or not all(isinstance(b, str) for b in (self.required_badge, self.cited_badge))):
            raise ValueError("Invalid posting evidence")


@dataclass(frozen=True)
class BoardSpec:
    """Trusted configuration for the single-page feed example."""

    company: str
    provider: str
    slug: str
    endpoint: str
    policy: int

    def __post_init__(self):
        parts = (self.company, self.provider, self.slug, self.endpoint)
        if (not all(isinstance(s, str) and s.strip() == s and s for s in parts)
                or type(self.policy) is not int or self.policy < 1):
            raise ValueError("Invalid board configuration")

    @property
    def key(self):
        return self.provider, self.slug.casefold()


@dataclass(frozen=True)
class FormCheck:
    """Synthetic observation from an independent, read-only form check."""

    source: str
    route: str
    scan: int
    checked: int
    upload_enabled: bool
    accepting: bool

    def ready(self, job, scan, now):
        return (type(self.scan) is int and self.scan == scan
                and type(self.checked) is int and type(now) is int
                and 0 <= self.checked <= now < self.checked + 60
                and self.source == job.source_key and self.route == job.apply_url
                and self.upload_enabled is True and self.accepting is True)
