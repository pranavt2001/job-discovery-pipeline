"""Informational publication labels."""
from datetime import timedelta

from .model import timestamp

POLICY_VERSION = 4
FRESHNESS_LABEL_HOURS = 24
CONFIRMED_FRESHNESS = "confirmed_published_24h"
OLDER_ORIGINAL = "confirmed_original_older_than_24h"
UNVERIFIED_ORIGINAL = "original_publication_unverified"
ORIGINAL_PUBLICATION_SOURCES = {"greenhouse": {"greenhouse.first_published"}}
FRESHNESS_PRIORITY = {CONFIRMED_FRESHNESS: 0, OLDER_ORIGINAL: 1, UNVERIFIED_ORIGINAL: 2}


def verified_original(job):
    evidence = job.timestamp_sources.get("original_published_at") or {}
    if (evidence.get("confidence") == "provider" and
            evidence.get("source") in ORIGINAL_PUBLICATION_SOURCES.get(job.provider, ())):
        return timestamp(job.original_published_at)
    return None


def publication_label(job, reference):
    if reference is None or reference.utcoffset() is None:
        raise ValueError("Publication classification requires a timezone-aware scan start")
    published = verified_original(job)
    if published is None or published > reference:
        return UNVERIFIED_ORIGINAL
    if reference - published <= timedelta(hours=FRESHNESS_LABEL_HOURS):
        return CONFIRMED_FRESHNESS
    return OLDER_ORIGINAL


def publication_priority(job):
    age_order = -verified_original(job).timestamp() if job.freshness == OLDER_ORIGINAL else 0
    return FRESHNESS_PRIORITY[job.freshness], age_order, "package_hold" in job.eligibility_flags, job.source_key
