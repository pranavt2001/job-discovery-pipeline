"""Adapters consume an injected get(url) reader. The demo uses only local fixtures."""
from dataclasses import dataclass, field
from datetime import datetime
import re
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

from .model import Job, UTC, add_date, canonical_url, iso, plain_html, source_id_from_url, timestamp


class SourceError(RuntimeError):
    """A failed request or a response that violates the provider contract."""


def with_query(url, **params):
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    query.update(params)
    return urlunsplit(parts._replace(query=urlencode(query)))


def list_field(payload, field):
    if not isinstance(payload, dict) or not isinstance(payload.get(field), list):
        raise SourceError(f"Expected JSON object with a {field} array")
    return payload[field]


def unique_locations(values, primary):
    return list(dict.fromkeys(value for value in values if value and value != primary))


def mode(value):
    return {"remote": "remote", "hybrid": "hybrid", "onsite": "on-site",
            "on-site": "on-site", "on site": "on-site"}.get(str(value).strip().lower())


def string_id(value):
    return str(value).strip() if value is not None and str(value).strip() else None


def get_job(company, posting_id, title, url, description, **extra):
    if not posting_id or not isinstance(title, str) or not title.strip() or not canonical_url(url):
        raise ValueError("Posting lacks a valid ID, title, or public URL")
    job = Job(company["name"], title.strip(), company["ats"], company["board_slug"],
              posting_id, url, description, **extra)
    for posted_url in (job.posting_url, job.apply_url):
        hosted_key = source_id_from_url(posted_url)
        if hosted_key and hosted_key != job.source_key.casefold():
            raise ValueError("Official URL identity does not match the source board/posting")
    return job


def greenhouse(company, data, cutoff, http, warnings):
    # Request missing description data regardless of publication age.
    if not data.get("content"):
        try:
            endpoint = company["api_endpoint"].split("?")[0].rstrip("/")
            detail = http.get(f"{endpoint}/{quote(str(data['id']), safe='')}?pay_transparency=true")
            if not isinstance(detail, dict) or str(detail.get("id")) != str(data["id"]):
                raise SourceError("Greenhouse detail ID did not match the listing")
            data = {**data, **{k: v for k, v in detail.items() if v is not None}}
        except SourceError as exc:
            warnings.append(str(exc))
    location = (data.get("location") or {}).get("name")
    departments = [item.get("name") for item in data.get("departments") or []]
    meta = {str(row.get("name", "")).lower(): row.get("value")
            for row in data.get("metadata") or []}
    offices = [item.get("name") for item in data.get("offices") or []]
    job = get_job(company, string_id(data.get("id")), data.get("title"), data.get("absolute_url"),
                  plain_html(data.get("content")),
                  apply_url=data.get("absolute_url"),
                  department=", ".join(filter(None, departments)) or None, location=location,
                  secondary_locations=unique_locations(offices, location),
                  work_mode=mode(meta.get("workplace type") or meta.get("work type")),
                  employment_type=meta.get("employment type") if
                  isinstance(meta.get("employment type"), str) else None,
                  compensation={"greenhouse_pay_input_ranges": data["pay_input_ranges"]}
                  if data.get("pay_input_ranges") else {},
                  requisition_id=string_id(data.get("requisition_id")))
    add_date(job, "original_published_at", data.get("first_published"), "greenhouse.first_published")
    add_date(job, "updated_at", data.get("updated_at"), "greenhouse.updated_at")
    return job


def address_label(address):
    address = address or {}
    address = address.get("postalAddress", address) or {}
    return ", ".join(address[k] for k in ("addressLocality", "addressRegion", "addressCountry")
                     if address.get(k)) or None


def ashby_location(location, address):
    label = address_label(address)
    if not location:
        return label
    if label and re.fullmatch(r"(?:fully )?remote|hybrid|on[ -]?site|flexible",
                              location.strip(), re.I):
        return f"{location} — {label}"
    return location


def ashby(company, data, cutoff, http, warnings):
    if data.get("isListed") is False:
        return None
    url = data.get("jobUrl")
    job_id = data.get("id") or (urlsplit(url).path.rstrip("/").split("/")[-1] if url else None)
    location = ashby_location(data.get("location"), data.get("address"))
    secondary = [ashby_location(loc.get("location"), loc.get("address"))
                 for loc in data.get("secondaryLocations") or []]
    job = get_job(company, string_id(job_id), data.get("title"), url,
                  plain_html(data.get("descriptionHtml")) or data.get("descriptionPlain") or "",
                  department=data.get("department") or data.get("team"), location=location,
                  secondary_locations=unique_locations(secondary, location),
                  work_mode=mode(data.get("workplaceType")),
                  employment_type=data.get("employmentType"), apply_url=data.get("applyUrl"),
                  compensation=data.get("compensation") or {},
                  requisition_id=string_id(data.get("requisitionId")))
    if not job.work_mode and data.get("isRemote"):
        job.eligibility_flags.append("provider_remote_or_hybrid")
    add_date(job, "latest_published_at", data.get("publishedAt"), "ashby.publishedAt")
    return job


def lever(company, data, cutoff, http, warnings):
    categories = data.get("categories") or {}
    location = categories.get("location")
    country = {"US": "United States", "CA": "Canada"}.get(data.get("country"))
    if country and (not location or re.fullmatch(r"remote|hybrid|on[ -]?site", location, re.I)):
        location = f"{location} — {country}" if location else country
    description = [data.get("descriptionPlain") or plain_html(data.get("description"))]
    for section in data.get("lists") or []:
        description.extend([section.get("text"), plain_html(section.get("content"))])
    description.append(data.get("additionalPlain") or plain_html(data.get("additional")))
    salary_text = data.get("salaryDescriptionPlain") or plain_html(data.get("salaryDescription"))
    if salary_text and not any(salary_text == item for item in description):
        description.append(salary_text)
    job = get_job(company, string_id(data.get("id")), data.get("text"), data.get("hostedUrl"),
                   "\n\n".join(filter(None, description)),
                   department=categories.get("department") or categories.get("team"),
                   employment_type=categories.get("commitment"), location=location,
                   secondary_locations=unique_locations(categories.get("allLocations") or [],
                                                        location),
                   work_mode=mode(data.get("workplaceType")), apply_url=data.get("applyUrl"),
                   requisition_id=string_id(data.get("requisitionId")),
                   compensation={"lever_salary_range": data["salaryRange"]}
                   if data.get("salaryRange") else {})
    # Real public responses can include a creation time in epoch milliseconds.
    # The public Posting API does not establish that this is a publication event.
    created = data.get("createdAt")
    if type(created) is int and 946_684_800_000 <= created < 4_102_444_800_000:
        job.timestamp_sources["provider_created_at"] = {
            "source": "lever.createdAt", "confidence": "creation_only",
            "value": iso(datetime.fromtimestamp(created / 1000, UTC)),
        }
    return job


ADAPTERS = {"greenhouse": greenhouse, "ashby": ashby, "lever": lever}


@dataclass
class Scan:
    jobs: list = field(default_factory=list)
    raw_count: int = 0
    errors: list = field(default_factory=list)
    listing_complete: bool = False

    @property
    def status(self):
        if self.listing_complete and not self.errors:
            return "success"
        return "partial" if self.listing_complete or self.raw_count else "failed"


def listing_pages(company, http):
    provider = company["ats"]
    endpoint = company["api_endpoint"]
    if provider in {"greenhouse", "ashby"}:
        body = http.get(endpoint)
        jobs = list_field(body, "jobs")
        yield jobs
        count = (body.get("meta") or {}).get("total")
        if count is not None and count != len(jobs):
            raise SourceError(f"Reported {count} jobs but returned {len(jobs)}")
        return
    if provider != "lever":
        raise SourceError(f"Unsupported ATS provider: {provider}")
    seen = set()
    offset = 0
    while True:
        jobs = http.get(with_query(endpoint, mode="json", skip=offset, limit=100))
        if not isinstance(jobs, list):
            raise SourceError("Expected a JSON array from Lever")
        if not jobs:
            return
        ids = {str(data.get("id")) for data in jobs if isinstance(data, dict)}
        if seen.intersection(ids):
            raise SourceError("Overlapping pages; listing changed or pagination was ignored")
        seen.update(ids)
        yield jobs
        offset += len(jobs)


def scan_board(company, http, cutoff):
    result = Scan()
    try:
        for page in listing_pages(company, http):
            result.raw_count += len(page)
            for raw in page:
                try:
                    job = ADAPTERS[company["ats"]](company, raw, cutoff, http, result.errors)
                    if job:
                        if not job.description.strip():
                            result.errors.append(f"{job.posting_id}: description unavailable")
                        result.jobs.append(job)
                except (KeyError, TypeError, ValueError, AttributeError, SourceError) as exc:
                    posting_id = raw.get("id") if isinstance(raw, dict) else None
                    result.errors.append(f"{posting_id or 'record'}: {exc}")
        result.listing_complete = True
    except (SourceError, KeyError, ValueError, TypeError, AttributeError) as exc:
        result.errors.append(str(exc))
    return result


def checked_listing(board, endpoint, payload):
    """Read a single jobs array under the stricter onboarding contract."""
    if endpoint != board.endpoint or board.provider not in ADAPTERS:
        raise SourceError("Unreviewed board route")
    rows = list_field(payload, "jobs")
    details = payload.get("meta")
    if details is not None and not isinstance(details, dict):
        raise SourceError("Invalid listing details")
    total = (details or {}).get("total", len(rows))
    if type(total) is not int or total != len(rows):
        raise SourceError("Inconsistent listing count")
    company = {"name": board.company, "ats": board.provider, "board_slug": board.slug}
    seen, jobs = set(), []
    for row in rows:
        if not isinstance(row, dict) or type(row.get("isListed")) is not bool:
            raise SourceError("Missing listing status")
        if not row["isListed"]:
            continue
        code = row.get("id")
        if not isinstance(code, str) or not code.strip() or code != code.strip() or code in seen:
            raise SourceError("Missing or repeated posting identity")
        seen.add(code)
        for field in ("jobUrl", "applyUrl"):
            route = row.get(field)
            if not isinstance(route, str) or re.search(r"[\s\\]", route):
                raise SourceError("Missing posting route")
            try:
                parts = urlsplit(route)
            except ValueError as error:
                raise SourceError("Invalid posting route") from error
            if (parts.scheme != "https" or not parts.hostname or parts.netloc != parts.hostname
                    or parts.fragment or parts.path.rstrip("/").split("/")[-1] != code):
                raise SourceError("Posting route does not match the listing")
        try:
            job = ADAPTERS[board.provider](company, row, None, None, [])
            if (not job or job.posting_id != code or job.apply_url != row["applyUrl"]
                    or not job.description.strip()):
                raise SourceError("Incomplete posting")
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise SourceError("Invalid posting data") from error
        jobs.append(job)
    return jobs
