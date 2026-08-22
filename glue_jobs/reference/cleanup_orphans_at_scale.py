"""Reclaim replica-only orphans at petabyte scale, from S3 Inventory.

RELATIONSHIP TO b_cleanup_orphans.py
------------------------------------
Same job, same safety bound, different enumeration source and different
execution shape. The sibling script is the readable one and is what the
walkthrough deploys; read its docstring first, because everything it says about
WHY replica orphans exist, why `remove_orphan_files` cannot be used, and why a
delete without a VersionId frees nothing applies here unchanged.

This one exists because the sibling has a ceiling. IT IS NOT A COST CEILING, and
saying otherwise was the first thing this file got wrong: an earlier version of
this docstring, of both CloudFormation templates and of both READMEs claimed
`ListObjectVersions` costs "$5.00 per million versions", making inventory 2,000x
cheaper. That was wrong by exactly the page size. LIST is $0.005 per 1,000
REQUESTS and one request returns up to 1,000 versions, so a million versions is
1,000 requests and half a cent, and a BILLION versions is $5.00. Inventory is
$2.50 for the same billion. A flat 2x, 4x counting the re-listing -- rounding
errors in both directions. Nobody should pick an enumeration strategy on that.

The actual ceiling is the SHAPE of the enumeration, and it is three O(n)
driver-side structures plus a serial request count:

  * A MILLION SEQUENTIAL ROUND-TRIPS per billion versions, issued one at a time
    from a single Glue driver, and a million more to verify. Paging is inherently
    serial -- each request needs the previous response's marker -- so no worker
    count changes it. At an optimistic 50 ms per round-trip (an assumption, not
    a measurement) that is ~14 hours before the first delete is issued.
  * `versions_by_key`, a driver dict holding every version of every key.
  * `.collect()` on every metadata table, materialising the reachable set in
    driver memory -- ~8 million paths on a 1 PB table at 128 MB per file.
  * `count(*)` per retained snapshot in the post-delete verification: up to ~30
    reads of the table, and `count(*)` is only metadata-resolvable while the
    table has no delete files.

Rule of thumb for choosing: the sibling is correct and much easier to reason
about up to roughly a million object versions -- 1,000 requests, a few hundred MB
of driver memory, minutes of wall clock. Past that its runtime and its driver
grow linearly while this one's do not. The money is not the deciding factor at
any size; the serial request count and the driver's memory are.

WHY INVENTORY IS SAFER HERE, NOT MERELY CHEAPER
-----------------------------------------------
This is counter-intuitive enough to be worth stating plainly, because "the data
is up to 48 hours stale" reads like a hazard.

The classic orphan-cleaner bug is a candidate list NEWER than the reachability
snapshot: a file written after metadata was read looks unreferenced, and gets
deleted. An inventory report inverts that. The candidate universe is a snapshot
of the bucket as it was up to 48 hours ago; the reachable set is computed now.
Every object created in between is ABSENT from the report and therefore cannot
be a candidate at all -- the report's staleness acts as a second, automatic
grace period on top of the explicit one. Staleness can only make this job miss
orphans. It cannot make it invent one.

And the delete itself is immune to staleness by construction, because it names
an immutable (key, versionId) pair. A version id identifies exactly one
sequence of bytes forever; it is never reassigned. So a row that was true 48
hours ago can only ever remove the bytes that row described, or fail with a
404. That is why a stale row is not a stale decision.

WHAT STALENESS DOES CORRUPT: THE ACCOUNTING, NOT THE SAFETY
-----------------------------------------------------------
Everything above is about correctness, and it held on the first real run. The
same run also showed what the argument does NOT cover, and the omission was
load-bearing. "Or fail with a 404" is not a failure. A `DeleteObjects` naming a
version that no longer exists returns that key inside `Deleted`, not `Errors`,
because S3 deletes are idempotent -- so a re-delete of something already gone
is reported as a successful reclaim of its bytes.

Measured: this script's first execution reported 10 orphan versions and 43,477
bytes reclaimed, verified 10/10 "gone", and finished SUCCEEDED having freed
nothing. All ten had been deleted 2 h 28 min earlier by the sibling LIST-based
cleaner. The report was delivered AFTER that cleanup but describes a snapshot
boundary from before it, so it still listed them -- and a bucket-state snapshot
cannot know about a deletion that happened after the boundary it describes.

That is not a variant of the classic orphan-cleaner bug and no amount of grace
window addresses it: the danger is not deleting a live file, it is BILLING
YOURSELF FOR A SAVING SOMEONE ELSE ALREADY MADE. A scheduled run reports it
again every day. `reclaim_verdict` and the pre-delete existence probe exist for
exactly this, and they work by checking BEFORE the delete, because afterwards an
already-absent version and a just-removed one are the same 404.

WHAT IS NOT SAFER, AND IS NEW
-----------------------------
A hazard that exists ONLY on this path and has no analogue in the sibling.

`ListObjectVersions` returns two separate arrays, `Versions` and
`DeleteMarkers`. The sibling reads the first and counts the second, so it cannot
delete a delete marker even by accident. Inventory puts both in ONE table,
distinguished by an `is_delete_marker` boolean, and a delete marker looks like
an ordinary orphan: it has a key, it has a real version id, it has size 0, and
it is not referenced by any Iceberg metadata, so every filter here passes it.

Deleting a delete marker does not free bytes. It RESURRECTS the object the
marker was hiding -- the previous version becomes current again. On this
replica that means an Iceberg file that something deliberately removed comes
back to life, and it comes back as a CURRENT version, which is precisely the
shape this job is trying to eliminate. So `is_delete_marker` is excluded, that
exclusion is one of the clauses proven load-bearing in the test file, and the
count of markers seen is logged rather than silently dropped.

`is_latest` IS DELIBERATELY NOT FILTERED
----------------------------------------
The instinct is to clean only noncurrent versions, since those are the ones a
lifecycle rule cannot reach and the ones the storage bill hides. That instinct
is exactly backwards on a replica, and acting on it produces a job that reports
a clean bucket forever.

`DeleteMarkerReplication: Disabled` means A's deletes never arrive. So when A
runs `expire_snapshots`, the files it deleted do not become noncurrent in B --
they stay CURRENT, because nothing in B ever deleted them. Measured on this
table: A went 28 objects -> 14, B went 28 -> 42 with ZERO deletes, and every
one of those 42 was `IsLatest=True`. A cleaner filtering to `is_latest = false`
would have found nothing to do while B accumulated ~$33,000/month of dead bytes
at 1 PB. Reachability, not currency, is the discriminator.

THE SAFETY BOUND IS UNCHANGED
-----------------------------
Reachable = every data file, delete file, manifest, manifest-list and Puffin
statistics file of EVERY snapshot listed in B's OWN current metadata.json. The
sibling's reasoning about replication lag and about rollback (metadata moves
forward while the snapshot moves backward) carries over verbatim, as does the
MRAP authority mapping that makes the walk read B's copies instead of A's.

What changed is only that the reachable set stays a DataFrame and the
comparison is a distributed anti-join, so nothing here is bounded by driver
memory.

STRUCTURE, AND WHY IT LOOKS DIFFERENT FROM THE SIBLING
------------------------------------------------------
Every decision that can delete data is a PURE FUNCTION at module scope, and the
Spark and boto3 imports live inside `main()`. That is not tidiness: pyspark
cannot be installed in the environment this repo is developed in, so a script
whose safety logic runs only under Glue is a script whose safety logic is never
tested. Written this way, `tests/test_cleanup_at_scale.py` imports this module
and drives every clause, every manifest guard and every failure verdict --
including at 10^6 rows against real Parquet -- with no Spark anywhere. Spark is
the distribution mechanism, not the decision maker.

MISSING REPORT = ABORT, NEVER "NO ORPHANS", AND NEVER A FALLBACK TO LIST
------------------------------------------------------------------------
The templates promise this in `EnableStorageInventory`'s description and the
promise is kept here. If the report is absent, unreadable, stale, checksum-
mismatched, built with `IncludedObjectVersions: Current`, or describes a
different bucket, this job REFUSES. It does not silently list instead (which
would turn a misconfiguration into a surprise five-figure request bill) and it
does not report an empty orphan set (which is the failure this repo has already
shipped once: a fetch that read nothing rendering as a healthy quiet window).

EXIT CODES: `raise SystemExit(0)` does NOT give Glue a successful run --
measured, the run reports FAILED with "User application exited with 1". So
normal completion falls off the end of `main()` and only genuine refusals raise.

EXECUTED, AND WHAT THAT DID AND DID NOT PROVE
---------------------------------------------
Run against a real report on 2026-08-16 (438-row report, `transactions` on
`iceberg-mrap-xr-replica-...-us-east-2`), dry then with `--execute true`. What
the run genuinely exercised, none of which had ever run before: the manifest
search and checksum check, the Parquet `fileSchema` parse, the funnel, the MRAP
authority remap (`arn:aws:s3::<A>:accesspoint:<alias>.mrap` -> this bucket), the
SQL/Python clause cross-check, the distributed delete, and both sampled
HeadObject verifications.

What it did NOT prove, and both gaps were found by measuring rather than by
reading the log:

  1. THE ANTI-JOIN NEVER FIRED. The candidate set and the reachable set were
     disjoint by construction -- the report describes a boundary before the
     current table was written, so 0 of the 19 live data files appear in it at
     all. `after 'not a metadata pointer': 10` and `orphan_versions=10` are the
     same number: the `left_anti` removed nothing. A broken `object_key_expr`
     (one that left the MRAP authority attached, matching nothing) would have
     produced byte-identical output. Only the test file covers that clause.
  2. ZERO BYTES WERE FREED, while the run reported 43,477. See the accounting
     section above. Fixed, in `reclaim_verdict`.

Still NOT verified: the multi-page listing path (this bucket is one page); the
`MD5checksum` of each data file listed in the manifest -- doing so would mean
reading the entire report through the driver, and a corrupt data file presents
as a Parquet read failure (an abort) rather than as silently missing rows; and
`verify_deep`, which has never been switched on.
"""
import hashlib
import json
import re
from collections import namedtuple
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# VERIFIED WIRE CONTRACT. Everything in this block is read from the S3
# documentation, not remembered, because a wrong column name here does not
# raise -- it produces a filter that matches nothing, and a filter that matches
# nothing reports a bucket with no orphans.
#
# `IncludedObjectVersions: All` adds VersionId, IsLatest and DeleteMarker to
# every report at no extra configuration. `Current` adds NONE of them, which is
# why its absence is detected from the schema and treated as a refusal.
#
# In PARQUET the column names are snake_case; in CSV they are the PascalCase
# names above. This job reads Parquet only (see REQUIRED_FORMAT).
# ---------------------------------------------------------------------------
COL_BUCKET = "bucket"
COL_KEY = "key"
COL_VERSION_ID = "version_id"
COL_IS_LATEST = "is_latest"
COL_IS_DELETE_MARKER = "is_delete_marker"
COL_SIZE = "size"
COL_LAST_MODIFIED = "last_modified_date"
COL_STORAGE_CLASS = "storage_class"

# Columns without which a delete is either impossible or unsafe. `version_id`
# and `is_delete_marker` are the two that `Current` omits, so requiring them is
# how a wrongly configured report is caught at run time rather than at review
# time. `size` and `last_modified_date` are OptionalFields in the
# configuration: without the first the reclaim figure is a lie, without the
# second the grace window is not narrowed, it is gone.
REQUIRED_COLUMNS = (
    COL_BUCKET, COL_KEY, COL_VERSION_ID, COL_IS_DELETE_MARKER,
    COL_SIZE, COL_LAST_MODIFIED,
)

# Parquet only. CSV is not merely less convenient: its key names are
# URL-ENCODED and must be decoded before comparison, and Iceberg partition
# directories carry '=' and can carry '%' in partition values, so a missed
# decode produces keys that silently fail to match the reachable set -- i.e.
# live files classed as orphans. CSV is also untyped, so `size` can arrive as a
# string and `last_modified_date` as a string that compares lexicographically.
# Refusing is safer than half-supporting.
REQUIRED_FORMAT = "Parquet"

# Manifest directory names are minute-resolution UTC and fixed width:
#   <prefix>/<source-bucket>/<config-id>/YYYY-MM-DDTHH-MMZ/manifest.json
# Anchored and strict on purpose. The report's DATA files live under
# `<config-id>/data/`, i.e. as a sibling of the timestamp directories, so a
# loose pattern picks up things that are not manifests.
MANIFEST_DIR = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}Z)/manifest\.json$")
MANIFEST_DIR_FORMAT = "%Y-%m-%dT%H-%MZ"

# S3 caps DeleteObjects at 1,000 keys per request. Not a tuning knob.
DELETE_BATCH_MAX = 1000

# Price List API, effective 2026-08-01, us-east-1. Used only to print what the
# run cost and what it would have cost by LIST, so the choice of enumeration
# source is visible in the job log rather than asserted in a README.
USD_PER_LIST_REQUEST = 0.005 / 1000
USD_PER_MILLION_INVENTORY_OBJECTS = 0.0025

# The factor a previous version of this repo dropped, turning a 2x cost
# difference into a claimed 2,000x one. Verified against the S3 API reference:
# ListObjectVersions "returns up to 1,000 key names. The response might contain
# fewer keys but will never contain more." One request, up to a thousand
# versions -- so per-REQUEST pricing is not per-object pricing.
LIST_PAGE_SIZE = 1000


# ===========================================================================
# PURE LAYER. Nothing below imports Spark or boto3, nothing below performs I/O,
# and everything that decides what may be deleted lives here.
# ===========================================================================

def object_key(uri):
    """The S3 key of an s3:// URI, discarding the authority.

    Identical normalization to the sibling script and to PointerSync. This is
    what makes the comparison authority-agnostic, which is the whole reason
    these scripts are correct where `remove_orphan_files` is not: every path
    inside B's metadata carries the MRAP authority
    (`s3://arn:aws:s3::<A>:accesspoint:<alias>.mrap/...`) while inventory rows
    carry a plain bucket name, and the two must compare equal.
    """
    rest = uri.split("://", 1)[-1]
    return rest.split("/", 1)[1] if "/" in rest else ""


# The Spark expression that must agree with `object_key` on every path in the
# metadata tables. `[^/]+` for the authority is load-bearing: the MRAP
# authority is an ARN and contains colons, so anything narrower silently fails
# to strip it and every reachable path is left prefixed -- which matches
# nothing, empties the reachable set, and makes the entire table a candidate.
# `tests/test_cleanup_at_scale.py` drives both implementations over the same
# corpus, including that ARN authority, and asserts they never disagree.
# The trailing `/?` is not cosmetic. Without it the two implementations
# DISAGREE on an authority-only URI (`s3://bucket`): `object_key` yields '' and
# the expression yields the URI unchanged. Neither is dangerous -- both produce
# a junk reachable key that matches nothing -- but a proven divergence is worth
# closing rather than explaining, because the next divergence might not be
# harmless and this one would have trained a reader to expect exceptions.
OBJECT_KEY_EXPR_TEMPLATE = "regexp_replace({col}, '^[a-zA-Z0-9]+://[^/]+/?', '')"


def object_key_expr(col):
    return OBJECT_KEY_EXPR_TEMPLATE.format(col=col)


# --- literal safety -------------------------------------------------------
# The bucket name, key prefix and cutoff are interpolated into a Spark SQL
# filter. Rather than trying to escape arbitrary text -- Spark's default string
# literals also honour backslash escapes, so escaping quotes alone is not
# enough -- anything outside a known-safe charset is REFUSED. A job that will
# not start is recoverable; a filter whose meaning changed because a quote
# closed early is not.
BUCKET_CHARS = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
# What is refused is exactly what can terminate or re-open a SQL string
# literal: the single quote and the backslash (Spark's default string literals
# honour backslash escapes, so escaping quotes alone is not sufficient).
#
# '%' and '_' are ALLOWED, and an earlier version of this pattern wrongly
# refused them "as LIKE metacharacters". They are not metacharacters here,
# because the prefix clause uses `startswith` rather than LIKE -- that is the
# entire reason it uses `startswith`. Worse, refusing '_' would have refused
# the majority of real table names: the prefix is derived from the table name,
# so `raw_events` or `order_items` would have made the job refuse to start
# while reporting a quoting concern that does not apply to it. A guard that
# blocks the common case gets deleted, and then the quote check goes with it.
PREFIX_CHARS = re.compile(r"^[^'\\\x00-\x1f]*$")


def as_utc(value):
    """Force a datetime to be UTC-aware. Pure.

    NOT cosmetic. Spark hands Python NAIVE datetimes, interpreted in the
    session time zone (pinned to UTC in `main`), while the grace cutoff is
    computed with `datetime.now(timezone.utc)` and is AWARE. Comparing the two
    raises `TypeError: can't compare offset-naive and offset-aware datetimes`
    -- and the comparison happens in the pre-delete re-assertion, i.e. the run
    would abort on a type error in the step whose entire job is to prove the
    filter is sound, after all the expensive work and immediately before the
    only useful part. Found by executing the predicate, not by reading it.
    """
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=timezone.utc)


def literal_problems(bucket, prefix):
    """Reasons the arguments cannot be safely interpolated into SQL. Pure."""
    problems = []
    if not BUCKET_CHARS.match(bucket or ""):
        problems.append(
            f"bucket {bucket!r} is not a syntactically valid S3 bucket name; "
            f"refusing to interpolate it into a filter")
    if prefix is None or not PREFIX_CHARS.match(prefix):
        problems.append(
            f"prefix {prefix!r} contains a single quote, a backslash or a "
            f"control character, any of which can change where the SQL string "
            f"literal ends. Rename the table -- do not escape it ad hoc.")
    return problems


# --- manifest location ----------------------------------------------------

def manifest_search_prefix(destination_prefix, source_bucket, config_id):
    """Where this bucket's reports for this configuration live.

    The config id is an ARGUMENT rather than something discovered, because the
    manifest body records neither the configuration id nor the configuration's
    `Prefix` filter -- verified by reading the documented manifest fields. The
    id appears only in the key path. So a job pointed at the wrong id would
    read another configuration's report, and if that configuration had a
    `Prefix` filter the report would be a PARTIAL universe of the bucket:
    fewer orphans found, no error, and a result that looks like a clean bucket.
    """
    base = (destination_prefix or "").strip("/")
    return f"{base}/{source_bucket}/{config_id}/" if base else \
        f"{source_bucket}/{config_id}/"


def newest_manifest(keys, search_prefix):
    """Pick the newest `manifest.json` under `search_prefix`. Pure.

    Returns `(key, generated_at)` or None. Sorted by the PARSED timestamp
    rather than lexicographically -- the format is fixed-width UTC so the two
    agree today, but parsing also validates the directory name, which is what
    keeps `<config-id>/data/...` and `hive/symlink.txt` out of the result.
    """
    found = []
    for key in keys:
        if not key.startswith(search_prefix):
            continue
        m = MANIFEST_DIR.match(key[len(search_prefix):])
        if not m:
            continue
        try:
            when = datetime.strptime(m.group(1), MANIFEST_DIR_FORMAT)
        except ValueError:
            # The regex accepts \d{2} for the day, so `2026-08-99T01-00Z` gets
            # this far and strptime raises. Skipping is right and crashing is
            # not: an unparseable directory name is not a reason to abandon a
            # perfectly good report from yesterday, and the alternative is the
            # job dying with a bare ValueError from inside a discovery helper
            # instead of one of its named refusals.
            continue
        found.append((when.replace(tzinfo=timezone.utc), key))
    if not found:
        return None
    generated_at, key = max(found)
    return key, generated_at


def checksum_problems(manifest_bytes, checksum_text):
    """Compare manifest.json against its delivered manifest.checksum. Pure.

    The checksum file holds the MD5 of manifest.json. MD5 here is S3's choice
    of integrity check for a delivery, not a security boundary, so this detects
    truncated or partially-written manifests -- which matter, because a
    truncated `files` array is a report that covers PART of the bucket and
    reads exactly like a bucket with fewer orphans.
    """
    if checksum_text is None:
        return ["manifest.checksum is missing; a truncated manifest would be "
                "indistinguishable from a smaller bucket"]
    expected = (checksum_text or "").strip().split()
    if not expected:
        return ["manifest.checksum is empty"]
    actual = hashlib.md5(manifest_bytes).hexdigest()  # noqa: S324
    if actual.lower() != expected[0].lower():
        return [f"manifest.json MD5 {actual} does not match delivered "
                f"checksum {expected[0]}"]
    return []


def _bucket_from_arn(value):
    """`arn:aws:s3:::name` -> `name`. Returns the input unchanged otherwise.

    `manifest.json` records `sourceBucket` as a PLAIN NAME and
    `destinationBucket` as an ARN. Comparing the two forms directly is a
    mismatch that never matches, so the shape difference is handled explicitly
    instead of being discovered as a puzzling refusal.
    """
    if isinstance(value, str) and value.startswith("arn:"):
        return value.rsplit(":", 1)[-1]
    return value


def schema_columns(file_schema):
    """Normalise a manifest `fileSchema` into a list of lowercase names.

    TWO FORMS, BOTH REAL, and this function got it wrong for the one that
    matters. A CSV report's `fileSchema` is a comma-separated list of column
    names ("bucket, key, size"). A PARQUET report's is a Parquet message type:

        message s3.inventory {  required binary bucket (STRING);
          optional int64 last_modified_date (TIMESTAMP(MILLIS,true)); ... }

    Splitting that on commas yields two fragments, neither of which is a column
    name -- and Parquet is the only format these templates request. The
    consequence was measured, not imagined: the first real inventory report ever
    fetched was refused, with the confident and WRONG diagnosis "this report was
    built with IncludedObjectVersions: Current. Set IncludedObjectVersions: All
    and wait for the next report" -- when the configuration was already `All`.
    An operator following that message changes nothing and waits forever.

    The commas inside `TIMESTAMP(MILLIS,true)` are why the CSV split cannot be
    made to work here; fields are separated by SEMICOLONS, and the annotation is
    stripped before the name is taken as the last token. The original spelling
    of this function came from the S3 documentation rather than from a report,
    which is exactly how the test fixture and the code came to share one wrong
    assumption and agree with each other.
    """
    if not isinstance(file_schema, str):
        return []
    s = file_schema.strip()
    if "{" in s and "}" in s:
        body = s[s.index("{") + 1:s.rindex("}")]
        cols = []
        for field in body.split(";"):
            # Drop a trailing logical-type annotation, which may itself contain
            # parentheses: `(TIMESTAMP(MILLIS,true))`.
            field = re.sub(r"\([^()]*(?:\([^()]*\)[^()]*)*\)\s*$", "",
                           field.strip()).strip()
            parts = field.split()
            # `<repetition> <type> <name>`, so a name alone is not a field.
            if len(parts) >= 2:
                cols.append(parts[-1].lower())
        return cols
    return [c.strip().lower() for c in s.split(",") if c.strip()]


def manifest_problems(manifest, source_bucket, inventory_bucket):
    """Every reason to refuse this manifest. Pure, and the list is the point.

    Returning ALL problems rather than the first keeps a misconfiguration from
    being fixed one abort at a time, and makes the test file able to assert
    which specific guard fired.
    """
    problems = []
    if not isinstance(manifest, dict):
        return ["manifest.json did not parse to an object"]

    got_source = _bucket_from_arn(manifest.get("sourceBucket"))
    if got_source != source_bucket:
        problems.append(
            f"manifest describes sourceBucket {got_source!r}, not "
            f"{source_bucket!r}. Deleting from a bucket the report does not "
            f"describe is the mis-routing this job exists to avoid.")

    got_dest = _bucket_from_arn(manifest.get("destinationBucket"))
    if got_dest != inventory_bucket:
        problems.append(
            f"manifest destinationBucket {got_dest!r} is not the bucket it was "
            f"read from ({inventory_bucket!r})")

    fmt = manifest.get("fileFormat")
    if fmt != REQUIRED_FORMAT:
        problems.append(
            f"fileFormat is {fmt!r}; this job reads {REQUIRED_FORMAT} only. "
            f"CSV keys are URL-encoded and CSV columns are untyped, and a "
            f"missed decode classes live files as orphans.")

    cols = schema_columns(manifest.get("fileSchema"))
    if not cols:
        # An unparseable schema must NOT present as `IncludedObjectVersions:
        # Current`. Those two failures need opposite responses -- change a
        # setting, versus fix this parser -- and conflating them is what sent an
        # operator to re-set a setting that was already correct.
        problems.append(
            f"fileSchema did not parse to any column names: "
            f"{manifest.get('fileSchema')!r}. Refusing rather than guessing, "
            f"and NOT concluding anything about IncludedObjectVersions: an "
            f"empty column list is a parser failure, not evidence about the "
            f"report's configuration.")
    else:
        missing = [c for c in REQUIRED_COLUMNS if c not in cols]
        if missing:
            problems.append(f"fileSchema is missing {missing}; got {cols}")
        if COL_VERSION_ID in missing or COL_IS_DELETE_MARKER in missing:
            # Named explicitly because this is the single most likely
            # misconfiguration and the generic message above does not say what
            # to change. `Current` omits VersionId, IsLatest and DeleteMarker.
            # Reachable only when the schema PARSED and genuinely lacks them.
            problems.append(
                "the absent version columns mean this report was built with "
                "IncludedObjectVersions: Current. A delete without a VersionId "
                "on a versioned bucket frees NOTHING -- it adds a delete "
                "marker. Set IncludedObjectVersions: All and wait for the next "
                "report.")

    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        problems.append(
            "manifest lists no data files. That is not an empty bucket, it is "
            "an unusable report; refusing rather than reporting zero orphans.")
    else:
        for i, f in enumerate(files):
            if not isinstance(f, dict) or not f.get("key"):
                problems.append(f"files[{i}] has no key")
    return problems


def data_file_uris(manifest):
    """The explicit list of report parts to read.

    Explicit, never a glob over the prefix, for two reasons. A glob spans
    report DATES, so it double-counts every unchanged object and mixes two
    snapshots into one candidate set. And the Hive-compatible `symlink.txt`
    that sits alongside them does not work with AWS Glue at all, and is
    unsupported for Parquet in Spark regardless -- so it must never be caught
    by a pattern.
    """
    bucket = _bucket_from_arn(manifest.get("destinationBucket"))
    return [f"s3://{bucket}/{f['key']}" for f in manifest.get("files") or []]


def staleness_problems(generated_at, now, max_age_hours):
    """Refuse a report that is too old, or one from the future. Pure.

    Staleness cannot make this job delete something it should not (see the
    docstring), so this guard is not protecting the delete. It is protecting
    against a report that STOPPED BEING DELIVERED: the configuration disabled,
    the destination policy broken, the bucket renamed. In that world every
    subsequent run reads the same frozen snapshot, finds the same orphans it
    already deleted, and reports a clean, quiet, entirely fictional pass while
    the replica grows without bound.

    A future timestamp is refused too. It means the manifest is not the one
    this job thinks it is, or a clock is wrong, and either way the age
    arithmetic below stops meaning anything.
    """
    problems = []
    age = now - generated_at
    if age > timedelta(hours=max_age_hours):
        problems.append(
            f"newest report is {age.total_seconds() / 3600:.1f}h old, over the "
            f"{max_age_hours}h limit. Refusing: this job never falls back to "
            f"ListObjectVersions. Not because listing is expensive -- it is "
            f"about $5 per billion versions -- but because it is one sequential "
            f"request per 1,000 versions from a single driver, so a fallback "
            f"turns a broken inventory configuration into a job that appears to "
            f"hang for hours. An error now is the better outcome.")
    if age < -timedelta(minutes=5):
        problems.append(
            f"newest report is timestamped {-age.total_seconds() / 60:.0f} "
            f"minutes in the FUTURE; refusing to reason about its age")
    return problems


# --- the candidate filter -------------------------------------------------
# ONE definition, two consumers. `sql` drives the distributed filter; `py` is
# the same clause as a predicate, used by the tests and by the driver-side
# re-assertion on a sample of what is about to be deleted.
#
# The duplication is real and is the price of not being able to run Spark SQL
# in a unit test. It is pinned rather than hoped away:
# `test_every_clause_is_load_bearing` mutates the fixture so that each clause
# is the ONLY thing standing between a row and deletion, and asserts the SQL
# form and the Python form agree on it. A clause that both forms ignore fails
# there rather than passing quietly in both.
Clause = namedtuple("Clause", "name sql py why")

CANDIDATE_CLAUSES = (
    Clause(
        name="right bucket",
        sql="{bucket_col} = '{bucket}'",
        py=lambda r, c: r.get(COL_BUCKET) == c["bucket"],
        why="The report is bucket-wide, and one destination can receive "
            "reports for many source buckets. A row naming another bucket, "
            "acted on here, is a delete against the wrong bucket -- the exact "
            "non-determinism that rules out MRAP-scoped deletes.",
    ),
    Clause(
        name="inside the table prefix",
        sql="startswith({key_col}, '{prefix}')",
        py=lambda r, c: (r.get(COL_KEY) or "").startswith(c["prefix"]),
        why="`startswith`, not LIKE. A LIKE pattern would treat '%' and '_' "
            "in a partition value as wildcards, widening the filter to keys "
            "this job has computed no reachability for.",
    ),
    Clause(
        name="not a delete marker",
        sql="NOT {marker_col}",
        py=lambda r, c: not r.get(COL_IS_DELETE_MARKER),
        why="Deleting a delete marker frees no bytes and RESURRECTS the "
            "object it was hiding, restoring a file something deliberately "
            "removed -- and restoring it as a CURRENT version. Inventory puts "
            "markers in the same table as real versions; ListObjectVersions "
            "does not, which is why the sibling script needs no such clause.",
    ),
    Clause(
        name="not a metadata pointer",
        sql="NOT endswith({key_col}, '.metadata.json')",
        py=lambda r, c: not (r.get(COL_KEY) or "").endswith(".metadata.json"),
        why="Never a candidate, by design. They are kilobytes, they are what "
            "PointerSync's lineage check and any incident diagnosis read, and "
            "Account B's catalog names one of them through the MRAP.",
    ),
    Clause(
        name="has a usable version id",
        sql="{vid_col} IS NOT NULL AND {vid_col} <> '' "
            "AND {vid_col} <> 'null'",
        py=lambda r, c: bool(r.get(COL_VERSION_ID)) and
        r.get(COL_VERSION_ID) != "null",
        why="A DeleteObject without a VersionId on a versioned bucket "
            "reclaims ZERO bytes while reporting success; it adds a delete "
            "marker. Refusing the row is the only alternative to silently "
            "degrading into that no-op.",
    ),
    Clause(
        name="size is known",
        sql="{size_col} IS NOT NULL",
        py=lambda r, c: r.get(COL_SIZE) is not None,
        why="A null size means the OptionalField was not requested. Skipping "
            "the row under-reports orphans, which is safe; keeping it would "
            "make the reclaim figure fiction. The count skipped is logged, "
            "because a silent skip is how a partial pass reads as a clean one.",
    ),
    Clause(
        name="older than the grace window",
        sql="{mtime_col} < timestamp '{cutoff}'",
        py=lambda r, c: r.get(COL_LAST_MODIFIED) is not None and
        as_utc(r[COL_LAST_MODIFIED]) < as_utc(c["cutoff_dt"]),
        why="Replication is per-object and unordered: a data file can land "
            "before the metadata.json that references it (measured gap ~1s on "
            "this table, unbounded in principle). Such a file is genuinely "
            "unreachable-yet-live and deleting it corrupts the next pointer "
            "advance. This is the only reason any of this is safe to automate.",
    ),
)


def candidate_sql(bucket, prefix, cutoff):
    """Render the full WHERE clause. Pure, and asserted fully substituted.

    An unsubstituted `{...}` would be a Spark parse error rather than a wrong
    answer, but it would surface as a stack trace from inside a distributed
    job. Catching it here names the clause.
    """
    subs = {
        "bucket": bucket, "prefix": prefix, "cutoff": cutoff,
        "bucket_col": COL_BUCKET, "key_col": COL_KEY,
        "marker_col": COL_IS_DELETE_MARKER, "vid_col": COL_VERSION_ID,
        "size_col": COL_SIZE, "mtime_col": COL_LAST_MODIFIED,
    }
    parts = []
    for clause in CANDIDATE_CLAUSES:
        rendered = clause.sql.format(**subs)
        if "{" in rendered or "}" in rendered:
            raise AssertionError(
                f"clause {clause.name!r} did not fully substitute: {rendered}")
        parts.append(f"({rendered})")
    return " AND ".join(parts)


def is_candidate_row(row, config):
    """The same decision as `candidate_sql`, one row at a time.

    `config` carries `bucket`, `prefix` and `cutoff_dt` (an aware datetime).
    Used by the tests and by the pre-delete re-assertion, which re-checks a
    sample of the rows Spark selected. That re-check is not redundant: it is
    the only thing that would catch the SQL and the Python having drifted
    apart, and it runs before any bytes are removed.
    """
    return all(clause.py(row, config) for clause in CANDIDATE_CLAUSES)


def failing_clauses(row, config):
    """Which clauses reject this row. For diagnosing a re-assertion failure."""
    return [c.name for c in CANDIDATE_CLAUSES if not c.py(row, config)]


def funnel_sql(bucket, prefix, cutoff):
    """One-pass CUMULATIVE attribution of what the filter removed.

    Cumulative, not per-clause. Per-clause counts overlap, so they do not sum
    to the total and a reader trying to reconcile them concludes the job has a
    bug. A funnel -- rows surviving clause 1, then 1 AND 2, then 1 AND 2 AND 3
    -- is monotonic and unambiguous, and it is what turns "0 orphans" from an
    unfalsifiable claim into a statement about which clause consumed the rows.
    Costs one extra aggregation over the report, not one scan per clause.
    """
    subs = {
        "bucket": bucket, "prefix": prefix, "cutoff": cutoff,
        "bucket_col": COL_BUCKET, "key_col": COL_KEY,
        "marker_col": COL_IS_DELETE_MARKER, "vid_col": COL_VERSION_ID,
        "size_col": COL_SIZE, "mtime_col": COL_LAST_MODIFIED,
    }
    cols, acc = ["count(*) AS rows_total"], []
    for i, clause in enumerate(CANDIDATE_CLAUSES):
        acc.append(f"({clause.sql.format(**subs)})")
        cols.append(f"sum(CASE WHEN {' AND '.join(acc)} THEN 1 ELSE 0 END) "
                    f"AS step_{i}")
    return ", ".join(cols)


def funnel_report(row, clause_names=None):
    """Render a funnel row as lines naming the clause that consumed each drop."""
    names = clause_names or [c.name for c in CANDIDATE_CLAUSES]
    lines = []
    prev = row["rows_total"]
    lines.append(f"rows in report (this bucket and every other): {prev}")
    for i, name in enumerate(names):
        cur = row[f"step_{i}"] or 0
        lines.append(f"  after {name!r}: {cur}  (-{prev - cur})")
        prev = cur
    return lines


# --- verification verdicts ------------------------------------------------

def head_verdict(status_code, error_code):
    """Classify a version-specific HeadObject result. Pure.

    THE 403 TRAP, and the reason this is a function rather than
    `except ClientError: pass`. A forbidden HeadObject does NOT return
    `AccessDenied` -- S3 returns `Code='403'` with no descriptive code, because
    HEAD has no response body to put one in. Treating any error as "the object
    is gone" therefore scores a permissions failure as a successful reclaim,
    and a run in which EVERY head was forbidden reports a perfect verification.
    Only 404 means gone. 403 means unknown, and unknown must fail the run.
    """
    if status_code == 404 or error_code in ("404", "NoSuchKey", "NoSuchVersion"):
        return "gone"
    if status_code == 200:
        return "present"
    return "unknown"


def sample_plan(total, fraction, minimum, maximum):
    """How many items to verify individually. Pure.

    A full re-listing to prove the bytes are gone is what makes the sibling
    unusable at scale: it re-pays the entire enumeration bill, AFTER the
    permanent delete, so the operator is left holding an unverifiable reclaim
    rather than a slow one. A version-specific HeadObject on a sample proves
    the same property per item at 1 request each.

    The floor matters more than the fraction. Any percentage of a small number
    rounds to zero, and a verification step that checked nothing prints exactly
    like one that checked everything -- the vacuous green this repo has shipped
    before. So a nonzero total always yields at least `minimum` checks, capped
    at the total.
    """
    if minimum < 1:
        raise AssertionError(
            f"sample floor {minimum} would allow a verification step that "
            f"checks nothing while printing like one that checked everything")
    if maximum < minimum:
        raise AssertionError(
            f"sample ceiling {maximum} is below the floor {minimum}; the "
            f"clamp order would then decide the answer silently")
    if total <= 0:
        return 0
    return min(max(int(total * fraction), minimum), maximum, total)


def current_orphan_count(agg_current, has_is_latest):
    """What to print for `of_which_current`. Three cases, two of which used to
    render identically.

    `unknown` means the report carries no `is_latest` column, so the question
    cannot be answered at all -- and that matters here more than it would
    elsewhere, because A's deletes never replicate, so the replica's orphans are
    CURRENT versions and this figure is the finding rather than a detail.

    A zero-row orphan set is a real answer of **zero**. But Spark's
    `SUM(CASE WHEN ...)` over an empty set returns NULL, so every clean run printed
    `of_which_current=None` -- sitting next to an `unknown` that means something
    entirely different, in a line an operator reads to decide whether a zero-orphan
    result is a clean bucket or a broken filter. Two distinct states rendered as
    two confusable spellings of "no number", which is the same shape as the
    `held_by_grace` trap: the output looked like an answer.

    The SQL now coalesces to 0. This function is the second line of defence and,
    unlike the SQL, something a test can drive without Spark.
    """
    if not has_is_latest:
        return "unknown"
    return 0 if agg_current is None else agg_current


def reclaim_verdict(sampled, present, gone, unknown, listed_bytes):
    """Whether the reclaim figure is supported by what existed BEFORE deleting.

    MEASURED FAILURE THIS GUARD EXISTS FOR. The first real execution of this
    script reported `orphan_versions=10 bytes=43,477`, then `deleted=10`, then
    `VERIFY deleted sample n=10: gone=10 still_present=0`, and finished
    SUCCEEDED. It freed ZERO bytes. All ten versions had already been deleted
    2 h 28 min earlier by the sibling LIST-based cleaner -- and the inventory
    report, delivered AFTER that run but describing a snapshot boundary from
    before it, still listed them.

    Nothing in the old checks could see it, because every one of them is
    satisfied by an object that does not exist:
      * `delete_objects` on an absent version is IDEMPOTENT. S3 puts it in
        `Deleted`, not `Errors`, so the arithmetic reconciliation balances.
      * a version-specific `HeadObject` on an absent version returns 404, which
        `head_verdict` correctly reports as "gone" -- the verdict it would give
        for a version this run had just removed.
      * `all_data_files` is unchanged either way.
    So "deleted=10, gone=10" is exactly what a successful reclaim looks like
    AND exactly what re-deleting nothing looks like. The two are
    indistinguishable after the fact; the only place they differ is BEFORE.

    This is the accounting hazard specific to inventory enumeration, and it is
    the counterpart to the safety argument in this module's docstring. Staleness
    genuinely cannot make this job invent an orphan -- but it can make the job
    bill itself for a reclaim another process already performed. A scheduled run
    would report the same fictional saving every day.

    NOT a refusal. The delete pass was harmless and the table is fine, so
    failing the run would page someone over a non-problem and teach them to
    disable the check. What must not survive is the NUMBER: a figure the sample
    contradicts is never printed as a reclaim.

    `unknown` IS fatal. A forbidden HeadObject returns Code='403', not
    'AccessDenied' (see `head_verdict`), so an unknown result means this
    function cannot tell an already-absent version from a live one -- and
    guessing in either direction is how a permissions failure gets scored as a
    perfect reclaim.
    """
    if unknown:
        return [], [f"{unknown} of {sampled} sampled candidate version(s) could "
                    f"not be checked for existence before deleting. A forbidden "
                    f"HeadObject returns Code='403', not 'AccessDenied', so an "
                    f"undetermined result is NOT evidence the version was "
                    f"absent -- and it is not evidence it was present either. "
                    f"Refusing to report any reclaim figure."]
    if sampled <= 0:
        return [], []
    if present == sampled:
        return [f"reclaim CONFIRMED by sample: {present}/{sampled} candidate "
                f"version(s) existed before the delete, so the {listed_bytes:,} "
                f"byte figure is supported."], []
    if present == 0:
        return [f"reclaim NOT SUPPORTED: 0 of {sampled} sampled candidate "
                f"version(s) existed before the delete. Bytes actually freed: 0. "
                f"The {listed_bytes:,} bytes this report attributed to them were "
                f"already reclaimed by something else -- another cleaner, a "
                f"lifecycle rule, or an operator -- between the report's snapshot "
                f"boundary and now. The report is not wrong and this run was not "
                f"unsafe; the SAVING is the fiction. Do not quote it."], []
    return [f"reclaim PARTIALLY supported: {present} of {sampled} sampled "
            f"candidate version(s) existed before the delete. {gone} were "
            f"already absent, so at most {int(listed_bytes * present / sampled):,} "
            f"of the {listed_bytes:,} listed bytes were freed by THIS run. The "
            f"figure is an extrapolation from a sample, not a measurement."], []


def delete_batches(pairs, size=DELETE_BATCH_MAX):
    """Chunk (key, version_id) pairs into DeleteObjects-sized requests."""
    if size < 1 or size > DELETE_BATCH_MAX:
        raise AssertionError(
            f"batch size {size} outside S3's 1..{DELETE_BATCH_MAX} limit")
    batch = []
    for pair in pairs:
        batch.append(pair)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def delete_response_problems(response, requested):
    """Reasons a DeleteObjects response is not a success. Pure.

    DeleteObjects returns HTTP 200 with a per-key `Errors` array, so boto3
    raises nothing when some or all of the deletes failed. A caller that only
    checks for an exception counts every one of them as reclaimed. This also
    reconciles the ARITHMETIC: `Deleted` plus `Errors` must account for every
    key requested, because a response that silently mentions fewer keys than
    were sent is not a response this job should interpret.
    """
    problems = []
    errors = response.get("Errors") or []
    deleted = response.get("Deleted") or []
    for e in errors:
        problems.append(f"{e.get('Key')} v={e.get('VersionId')}: "
                        f"{e.get('Code')} {e.get('Message')}")
    if len(deleted) + len(errors) != requested:
        problems.append(
            f"response accounts for {len(deleted) + len(errors)} of "
            f"{requested} requested keys; refusing to guess about the rest")
    return problems


def cost_note(rows_in_report, versions_in_prefix):
    """What the enumeration cost, what LIST would have cost, and in how many
    requests. Pure.

    CORRECTED, and the correction is why this reports requests at all. An
    earlier version of this repo claimed in both READMEs, both CloudFormation
    templates and this module's docstring that ListObjectVersions costs "$5.00
    per million versions", making inventory 2,000x cheaper. That was wrong by
    exactly the page size: LIST is $0.005 per 1,000 REQUESTS, and one request
    returns up to 1,000 versions (verified against the S3 API reference -- the
    response "might contain fewer keys but will never contain more"). So a
    million versions is 1,000 requests and half a cent. The true ratio is a flat
    2x, 4x once the post-delete re-listing a LIST-based cleaner needs is
    counted, and in absolute terms it is $5 per BILLION versions either way.

    Nobody should choose between these on price. The number that actually rules
    LIST out is the REQUEST COUNT, because those requests are serial round-trips
    from a single driver -- so it is printed alongside the dollars, and it is the
    figure to quote.
    """
    inv = rows_in_report / 1e6 * USD_PER_MILLION_INVENTORY_OBJECTS
    requests = -(-versions_in_prefix // LIST_PAGE_SIZE)  # ceil, no import
    lst = requests * USD_PER_LIST_REQUEST * 2
    return (f"enumeration: ${inv:,.4f} by inventory ({rows_in_report:,} rows) "
            f"vs ${lst:,.2f} by ListObjectVersions over "
            f"{versions_in_prefix:,} versions -- and {requests:,} SEQUENTIAL "
            f"requests, doubled to {requests * 2:,} by the re-listing the "
            f"sibling script needs to prove the bytes are gone. The dollars are "
            f"a rounding error at any size; the request count is the reason "
            f"this job exists. Rates from the Price List API, effective "
            f"2026-08-01, us-east-1.")


# ===========================================================================
# EXECUTION LAYER. Spark and boto3 live here and nowhere else.
# ===========================================================================

def main():  # noqa: C901 -- linear, and splitting it would hide the ordering
    import sys

    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    REQUIRED = ["JOB_NAME", "database", "table_name", "replica_bucket",
                "inventory_bucket", "inventory_config_id", "grace_hours",
                "execute"]
    # Optional arguments are resolved only if present. getResolvedOptions
    # raises for any name it is given and cannot find, so listing them
    # unconditionally would make every one of them mandatory in the Glue job
    # definition -- and a job that will not start because a tuning knob is
    # absent is a job nobody runs.
    OPTIONAL = {"inventory_prefix": "inventory",
                "max_inventory_age_hours": "48",
                "verify_sample_min": "25",
                "verify_sample_max": "1000",
                "verify_sample_fraction": "0.001",
                "verify_deep": "false"}
    args = getResolvedOptions(sys.argv, REQUIRED)
    present = [k for k in OPTIONAL if f"--{k}" in sys.argv]
    args.update(getResolvedOptions(sys.argv, present) if present else {})
    for k, v in OPTIONAL.items():
        args.setdefault(k, v)

    DB = args["database"]
    TBL = args["table_name"]
    BUCKET = args["replica_bucket"]
    INV_BUCKET = args["inventory_bucket"]
    INV_CONFIG = args["inventory_config_id"]
    INV_PREFIX = args["inventory_prefix"]
    GRACE_HOURS = int(args["grace_hours"])
    MAX_AGE_HOURS = float(args["max_inventory_age_hours"])
    EXECUTE = args["execute"].strip().lower() == "true"
    DEEP = args["verify_deep"].strip().lower() == "true"
    T = f"glue_catalog.{DB}.{TBL}"
    PREFIX = f"{TBL}/"

    # Refuse before touching anything if the arguments cannot be interpolated
    # into a filter without changing its meaning.
    lit = literal_problems(BUCKET, PREFIX)
    if lit:
        raise SystemExit("[SCALE] ABORT: " + "; ".join(lit))

    spark = GlueContext(SparkContext.getOrCreate()).spark_session

    # UTC, set and then ASSERTED. `last_modified_date` is a Parquet timestamp
    # and the grace cutoff is rendered as a bare `timestamp '...'` literal,
    # which Spark interprets in the SESSION time zone. A driver in a non-UTC
    # zone would therefore shift the grace window by that offset -- widening
    # it west of UTC, and NARROWING it east, which is the direction that
    # deletes in-flight replicas. Nothing about the run would look wrong.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC", (
        "session time zone is not UTC; the grace window would be offset")

    # -------------------------------------------------------------------
    # READ B's OWN COPIES, NOT ACCOUNT A's. Must precede the first reference
    # to glue_catalog: Spark instantiates a v2 catalog lazily on first use and
    # reads the conf at that moment. Same mechanism and same reasoning as the
    # sibling script -- B's metadata paths carry the MRAP authority, the MRAP
    # is active-active, and the walk otherwise reads Account A's copies across
    # the Region and 404s the moment A expires a snapshot, which is the only
    # scenario this job exists for.
    #
    # CORRECTED 2026-08-17: this block does NOT prevent that. The identical
    # mapping was measured decorative on the reader job -- pointed at a bucket
    # that has never existed it read all 84,696,183 rows with zero NoSuchBucket
    # (findings/04-adversarial-review.md, 12af) -- because the conf write lands
    # after Spark has cached the catalog and Iceberg has frozen the mapping in a
    # final field. The line below reports a conf write, not a route.
    # -------------------------------------------------------------------
    _loc = spark.sql(f"DESCRIBE TABLE EXTENDED {T}").filter(
        "col_name = 'Location'").collect()[0]["data_type"]
    _auth = _loc.split("://", 1)[1].split("/", 1)[0]
    if ":accesspoint" in _auth:
        _k = f"spark.sql.catalog.glue_catalog.s3.access-points.{_auth}"
        spark.conf.set(_k, BUCKET)
        print(f"[SCALE] authority mapping STORED (a conf write, NOT proof the "
              f"walk reads locally -- decorative on the reader, 12af): "
              f"{_auth} -> {BUCKET}")
        assert spark.conf.get(_k) == BUCKET, (
            "the authority mapping was not even stored in the Spark conf")
    else:
        print(f"[SCALE] table location authority is {_auth} "
              f"(not MRAP-scoped); no mapping applied")

    import boto3  # noqa: E402  (after Spark init, matching the other scripts)
    from botocore.exceptions import ClientError  # noqa: E402

    s3 = boto3.client("s3")
    now = datetime.now(timezone.utc)
    cutoff_dt = now - timedelta(hours=GRACE_HOURS)
    cutoff = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")
    cfg = {"bucket": BUCKET, "prefix": PREFIX, "cutoff_dt": cutoff_dt}

    print(f"[SCALE] table={T} bucket={BUCKET} grace_hours={GRACE_HOURS} "
          f"cutoff={cutoff}Z execute={EXECUTE}")

    # -------------------------------------------------------------------
    # 1. LOCATE AND VALIDATE THE REPORT. Every failure in this section is a
    #    refusal. None of them may become "no orphans found".
    # -------------------------------------------------------------------
    search = manifest_search_prefix(INV_PREFIX, BUCKET, INV_CONFIG)
    print(f"[SCALE] looking for manifests under s3://{INV_BUCKET}/{search}")
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=INV_BUCKET, Prefix=search):
        keys.extend(o["Key"] for o in page.get("Contents") or [])
    # A handful of LIST requests against the inventory destination, not the
    # table bucket: one per 1,000 report keys, which at 14 days of daily
    # reports is one request.
    found = newest_manifest(keys, search)
    if not found:
        raise SystemExit(
            f"[SCALE] ABORT: no manifest.json under s3://{INV_BUCKET}/{search} "
            f"({len(keys)} key(s) present). This is a REFUSAL, not an empty "
            f"orphan set: check EnableStorageInventory is true, that the "
            f"configuration id is {INV_CONFIG!r}, that the destination bucket "
            f"policy allows s3:PutObject from s3.amazonaws.com, and that at "
            f"least one daily delivery has had time to land.")
    manifest_key, generated_at = found
    print(f"[SCALE] manifest={manifest_key} generated_at={generated_at:%FT%TZ}")

    raw = s3.get_object(Bucket=INV_BUCKET, Key=manifest_key)["Body"].read()
    try:
        chk = s3.get_object(
            Bucket=INV_BUCKET,
            Key=manifest_key.rsplit("/", 1)[0] + "/manifest.checksum"
        )["Body"].read().decode()
    except ClientError as exc:
        raise SystemExit(f"[SCALE] ABORT: manifest.checksum unreadable "
                         f"({exc.response.get('Error', {}).get('Code')})")
    problems = checksum_problems(raw, chk)
    manifest = None
    if not problems:
        try:
            manifest = json.loads(raw)
        except ValueError as exc:
            problems.append(f"manifest.json did not parse: {exc}")
    if manifest is not None:
        problems += manifest_problems(manifest, BUCKET, INV_BUCKET)
    problems += staleness_problems(generated_at, now, MAX_AGE_HOURS)
    if problems:
        raise SystemExit("[SCALE] ABORT: the inventory report is unusable, so "
                         "this run is a REFUSAL and not a clean pass:\n  - "
                         + "\n  - ".join(problems))
    uris = data_file_uris(manifest)
    print(f"[SCALE] report OK: {len(uris)} part file(s), "
          f"schema={schema_columns(manifest.get('fileSchema'))}")

    # -------------------------------------------------------------------
    # 2. REACHABLE SET, as a DataFrame. Never collected to the driver: ~8
    #    million paths on a 1 PB table at 128 MB per file.
    # -------------------------------------------------------------------
    def keys_of(sql, col, label):
        df = spark.sql(sql).where(f"{col} IS NOT NULL").selectExpr(
            f"{object_key_expr(col)} AS key")
        print(f"[SCALE]   {label}: queued")
        return df

    parts = [
        keys_of(f"SELECT file_path FROM {T}.all_data_files",
                "file_path", "all_data_files"),
        keys_of(f"SELECT file_path FROM {T}.all_delete_files",
                "file_path", "all_delete_files"),
        keys_of(f"SELECT path FROM {T}.all_manifests", "path", "all_manifests"),
        keys_of(f"SELECT manifest_list FROM {T}.snapshots",
                "manifest_list", "snapshots.manifest_list"),
    ]

    # PUFFIN / STATISTICS FILES. Referenced by the `statistics` and
    # `partition-statistics` arrays in metadata.json and present in NONE of the
    # four metadata tables above. On a table carrying an NDV sketch they would
    # be classed as unreachable and PERMANENTLY DELETED, breaking the CBO. Both
    # arrays are empty on the POC table, which is exactly why this gap survives
    # review: every dry run reports the correct answer. format-version 3 makes
    # it likelier, since v3 encodes deletion vectors in Puffin files.
    try:
        _ptr = spark.sql(
            f"SELECT file FROM {T}.metadata_log_entries "
            f"ORDER BY timestamp DESC LIMIT 1").collect()[0]["file"]
        _mj = json.loads(
            s3.get_object(Bucket=BUCKET, Key=object_key(_ptr))["Body"].read())
        stat_keys = set()
        for _arr in ("statistics", "partition-statistics"):
            for _e in _mj.get(_arr) or []:
                _p = _e.get("statistics-path") or _e.get("statistics_path")
                if _p:
                    stat_keys.add(object_key(_p))
        print(f"[SCALE]   statistics/puffin files: {len(stat_keys)}")
        if stat_keys:
            parts.append(spark.createDataFrame(
                [(k,) for k in sorted(stat_keys)], "key string"))
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(
            f"[SCALE] ABORT: could not read statistics/partition-statistics "
            f"from B's metadata ({type(exc).__name__}: {exc}). Any Puffin "
            f"statistics file would otherwise be treated as an orphan.")

    reachable = parts[0]
    for p in parts[1:]:
        reachable = reachable.unionByName(p)
    reachable = reachable.distinct().cache()
    n_reachable = reachable.count()
    n_data = spark.sql(f"SELECT count(*) c FROM {T}.all_data_files") \
        .collect()[0]["c"]
    snap_ids = [r["snapshot_id"] for r in
                spark.sql(f"SELECT snapshot_id FROM {T}.snapshots").collect()]
    print(f"[SCALE] reachable_keys={n_reachable} data_files={n_data} "
          f"snapshots_retained={len(snap_ids)}")

    # An empty reachable set makes every object a candidate. Never proceed.
    if n_reachable == 0:
        raise SystemExit("[SCALE] ABORT: reachable set is empty -- refusing "
                         "to treat the whole table as orphaned")
    if n_data == 0:
        raise SystemExit("[SCALE] ABORT: no reachable DATA files -- metadata "
                         "looks wrong, refusing to delete anything")

    # -------------------------------------------------------------------
    # 3. CANDIDATES: in the report, matching every clause, not reachable.
    # -------------------------------------------------------------------
    inv = spark.read.parquet(*uris)
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in inv.columns]
    if missing_cols:
        # The manifest's fileSchema already agreed these exist. If the Parquet
        # disagrees with the manifest, trust neither.
        raise SystemExit(
            f"[SCALE] ABORT: report Parquet lacks {missing_cols} even though "
            f"the manifest fileSchema listed them; got {inv.columns}")

    inv.createOrReplaceTempView("inventory_raw")
    funnel = spark.sql(
        f"SELECT {funnel_sql(BUCKET, PREFIX, cutoff)} FROM inventory_raw"
    ).collect()[0]
    for line in funnel_report(funnel):
        print(f"[SCALE]   {line}")

    markers = spark.sql(
        f"SELECT count(*) c FROM inventory_raw WHERE {COL_BUCKET} = '{BUCKET}' "
        f"AND startswith({COL_KEY}, '{PREFIX}') AND {COL_IS_DELETE_MARKER}"
    ).collect()[0]["c"]
    print(f"[SCALE]   delete markers in prefix (excluded -- deleting one "
          f"RESURRECTS the object it hides): {markers}")

    # Built as a list rather than a literal tuple because `is_latest` and
    # `storage_class` are reported on but not required. An earlier version wrote
    # `COL_STORAGE_CLASS if ... else COL_KEY`, which selected `key` TWICE when
    # the column was absent -- an ambiguous duplicate name, and every later
    # `r[COL_STORAGE_CLASS]` a KeyError, in the branch that only runs on a
    # report configured without the optional field.
    sel = [COL_KEY, COL_VERSION_ID, COL_SIZE, COL_LAST_MODIFIED]
    sel += [c for c in (COL_IS_LATEST, COL_STORAGE_CLASS) if c in inv.columns]

    # Distinct column names on both sides, so the join condition can never be
    # ambiguous and `orphans` carries only the candidate columns.
    cand = inv.where(candidate_sql(BUCKET, PREFIX, cutoff)).select(*sel)
    reach = reachable.withColumnRenamed("key", "reachable_key")
    orphans = cand.join(
        reach, cand[COL_KEY] == reach["reachable_key"], "left_anti").cache()

    aggs = ["count(*) AS versions", f"count(DISTINCT {COL_KEY}) AS keys",
            f"coalesce(sum({COL_SIZE}), 0) AS bytes"]
    if COL_IS_LATEST in sel:
        # coalesce for the same reason `bytes` has it: SUM over an empty set is
        # NULL, not 0, and a clean run has an empty orphan set by definition. See
        # current_orphan_count() for why printing that NULL was worse than untidy.
        aggs.append(f"coalesce(sum(CASE WHEN {COL_IS_LATEST} THEN 1 ELSE 0 END), 0) "
                    f"AS current_versions")
    agg = orphans.selectExpr(*aggs).collect()[0]
    current = current_orphan_count(
        agg["current_versions"] if COL_IS_LATEST in sel else None,
        COL_IS_LATEST in sel)
    print(f"[SCALE] orphan_versions={agg['versions']} "
          f"orphan_keys={agg['keys']} bytes={agg['bytes']:,} "
          f"of_which_current={current}")
    # `of_which_current` is expected to be most of them, and that is the whole
    # finding: DeleteMarkerReplication: Disabled means A's expiries arrive as
    # CURRENT versions here. A run reporting 0 current orphans on a replica
    # that has seen an expire_snapshots is more likely to be a broken filter
    # than a clean bucket.
    # step_1 is the row count after the bucket and prefix clauses and BEFORE
    # delete markers are excluded -- i.e. exactly what ListObjectVersions would
    # have had to page through, since it pays for markers too.
    print(f"[SCALE] {cost_note(funnel['rows_total'], funnel['step_1'])}")

    if COL_STORAGE_CLASS in inv.columns:
        for r in orphans.groupBy(COL_STORAGE_CLASS).count().collect():
            note = " -- DELETING THIS EARLY MAY INCUR AN EARLY-DELETION " \
                   "CHARGE FOR THE REMAINDER OF ITS MINIMUM DURATION" \
                   if (r[COL_STORAGE_CLASS] or "") in (
                       "GLACIER", "DEEP_ARCHIVE", "GLACIER_IR",
                       "STANDARD_IA", "ONEZONE_IA") else ""
            print(f"[SCALE]   storage class {r[COL_STORAGE_CLASS]}: "
                  f"{r['count']}{note}")

    # -------------------------------------------------------------------
    # 4. PROVE THE BOUND, BEFORE ANY DELETE.
    # -------------------------------------------------------------------
    overlap = orphans.join(
        reach, orphans[COL_KEY] == reach["reachable_key"], "inner"
    ).limit(5).collect()
    if overlap:
        raise SystemExit(
            f"[SCALE] ABORT: the anti-join let through {len(overlap)}+ "
            f"reachable key(s), e.g. {[r['key'] for r in overlap][:3]}. The "
            f"set arithmetic is wrong; nothing has been deleted.")

    # Re-check a SAMPLE of what Spark selected using the Python predicate. The
    # only thing that can catch the SQL and Python forms of a clause having
    # drifted apart, and it runs before any bytes are removed.
    n_check = sample_plan(agg["versions"],
                          float(args["verify_sample_fraction"]),
                          int(args["verify_sample_min"]),
                          int(args["verify_sample_max"]))
    # COLLECTED ONCE, then reused for the predicate re-check, the pre-delete
    # existence probe and the post-delete verification. Previously each of those
    # called `orphans.limit(n_check).collect()` separately, and `limit` without
    # an ORDER BY is not required to return the same rows on two actions -- so
    # the step that verified the deletes could be verifying rows the step that
    # re-checked the predicate had never seen. Same count, different rows, no
    # symptom.
    sample_rows = orphans.limit(n_check).collect() if n_check else []

    if n_check:
        bad = []
        for r in sample_rows:
            row = {COL_BUCKET: BUCKET, COL_KEY: r[COL_KEY],
                   COL_VERSION_ID: r[COL_VERSION_ID], COL_SIZE: r[COL_SIZE],
                   COL_IS_DELETE_MARKER: False,
                   COL_LAST_MODIFIED: r[COL_LAST_MODIFIED]}
            if not is_candidate_row(row, cfg):
                bad.append((r[COL_KEY], failing_clauses(row, cfg)))
        if bad:
            raise SystemExit(
                f"[SCALE] ABORT: {len(bad)} of {n_check} sampled candidates "
                f"are REJECTED by the Python form of the same filter, e.g. "
                f"{bad[:3]}. The SQL and Python clause definitions have "
                f"diverged; nothing has been deleted.")
        print(f"[SCALE] re-checked {n_check} candidate(s) against the pure "
              f"predicate: all agree")
    elif agg["versions"]:
        raise SystemExit("[SCALE] ABORT: sample_plan returned 0 checks for a "
                         "nonempty candidate set")

    # -------------------------------------------------------------------
    # 5. DELETE, distributed. Then verify by sampled HeadObject.
    # -------------------------------------------------------------------
    if not agg["versions"]:
        print("[SCALE] nothing to reclaim")
    elif not EXECUTE:
        for r in orphans.limit(50).collect():
            print(f"[SCALE]   ORPHAN {r[COL_SIZE]:>12} {r[COL_KEY]} "
                  f"v={r[COL_VERSION_ID]}")
        if agg["versions"] > 50:
            print(f"[SCALE]   ... {agg['versions'] - 50} further line(s) "
                  f"suppressed, {agg['versions']} in total. The counts above "
                  f"are authoritative; this listing is a sample.")
        print(f"[SCALE] DRY RUN -- would permanently delete "
              f"{agg['versions']} version(s) across {agg['keys']} key(s) "
              f"({agg['bytes']:,} bytes). Re-run with --execute true.")
    else:
        # -----------------------------------------------------------------
        # PRE-DELETE EXISTENCE PROBE. Must happen HERE -- before the delete --
        # because afterwards an already-absent version and a just-deleted one
        # are the same 404. One HeadObject per sampled row; see
        # `reclaim_verdict` for the measured run this exists for.
        # -----------------------------------------------------------------
        pre_present = pre_gone = pre_unknown = 0
        for r in sample_rows:
            try:
                s3.head_object(Bucket=BUCKET, Key=r[COL_KEY],
                               VersionId=r[COL_VERSION_ID])
                verdict = "present"
            except ClientError as exc:
                err = exc.response.get("Error", {}) or {}
                verdict = head_verdict(
                    (exc.response.get("ResponseMetadata") or {})
                    .get("HTTPStatusCode"), err.get("Code"))
            pre_present += verdict == "present"
            pre_gone += verdict == "gone"
            pre_unknown += verdict == "unknown"
        print(f"[SCALE] PRE-DELETE existence sample n={len(sample_rows)}: "
              f"present={pre_present} already_gone={pre_gone} "
              f"unknown={pre_unknown}")

        # Deletes are issued from the EXECUTORS. From the driver they would be
        # serial: at 10^7 orphans and 1,000 per request that is 10,000
        # round-trips in sequence, which is hours during which the job holds a
        # verified-correct candidate set it has not finished acting on.
        bucket_name, batch_max = BUCKET, DELETE_BATCH_MAX

        def delete_partition(rows):
            """Delete this partition's versions; yield ONE summary row.

            One row per partition, not one per failure. Two reasons, and the
            first is a correctness bug rather than a preference.

            `mapPartitions(...).take(n)` evaluates partitions incrementally and
            STOPS once it has n elements. Yielding one element per failure
            therefore means that as soon as 50 failures accumulate, Spark stops
            scheduling partitions -- and every partition it never scheduled
            never issued its deletes. A partial permissions problem would
            silently abandon most of the reclaim while the job reported
            failures it did handle. Collecting a bounded summary per partition
            forces every partition to run.

            The second reason: an unbounded `.collect()` of failure strings is
            10^7 strings through the driver in the worst case.
            """
            import boto3 as _b
            client = _b.client("s3")
            requested = deleted = n_problems = 0
            problems = []
            for chunk in delete_batches(
                    [(r[COL_KEY], r[COL_VERSION_ID]) for r in rows],
                    batch_max):
                # Quiet=False on purpose: the arithmetic reconciliation in
                # delete_response_problems needs the `Deleted` array, and a
                # quiet response cannot distinguish "all succeeded" from "the
                # service mentioned nothing".
                resp = client.delete_objects(
                    Bucket=bucket_name,
                    Delete={"Objects": [{"Key": k, "VersionId": v}
                                        for k, v in chunk],
                            "Quiet": False})
                requested += len(chunk)
                deleted += len(resp.get("Deleted") or [])
                found = delete_response_problems(resp, len(chunk))
                n_problems += len(found)
                if len(problems) < 3:
                    problems.extend(found[:3 - len(problems)])
            yield (requested, deleted, n_problems, problems)

        summaries = orphans.rdd.mapPartitions(delete_partition).collect()
        requested = sum(s[0] for s in summaries)
        deleted = sum(s[1] for s in summaries)
        n_failed = sum(s[2] for s in summaries)
        failures = [p for s in summaries for p in s[3]]
        print(f"[SCALE] delete pass: partitions={len(summaries)} "
              f"requested={requested} deleted={deleted} "
              f"of {agg['versions']} candidate version(s)")
        if requested != agg["versions"]:
            # Not fatal on its own -- it is reported and then the verification
            # below decides -- but it must never pass unremarked, because a
            # partition that never ran is exactly what a silently truncated
            # delete pass looks like.
            print(f"[SCALE] WARNING: {agg['versions'] - requested} candidate "
                  f"version(s) were never sent to DeleteObjects")
        if n_failed:
            # Reported now, raised only AFTER verification runs -- an operator
            # whose deletes partly failed needs the verification numbers most.
            print(f"[SCALE] {n_failed} delete failure(s) reported, "
                  f"e.g. {failures[:3]}")

        # VERIFY, by version-specific HeadObject on a sample, instead of the
        # full re-listing the sibling performs. Same property proven per item,
        # at one request each rather than re-paying the whole enumeration after
        # the bytes are already gone.
        gone = present = unknown = 0
        for r in sample_rows:
            try:
                s3.head_object(Bucket=BUCKET, Key=r[COL_KEY],
                               VersionId=r[COL_VERSION_ID])
                verdict = "present"
            except ClientError as exc:
                err = exc.response.get("Error", {}) or {}
                verdict = head_verdict(
                    (exc.response.get("ResponseMetadata") or {})
                    .get("HTTPStatusCode"), err.get("Code"))
            gone += verdict == "gone"
            present += verdict == "present"
            unknown += verdict == "unknown"
        print(f"[SCALE] VERIFY deleted sample n={n_check}: gone={gone} "
              f"still_present={present} unknown={unknown}")

        # The reclaim FIGURE, judged against what existed beforehand. Printed
        # before the pass/fail checks below so it appears even on a run that
        # then raises: an operator diagnosing a partial failure needs to know
        # whether the bytes were ever there.
        verdict_lines, verdict_fatal = reclaim_verdict(
            len(sample_rows), pre_present, pre_gone, pre_unknown, agg["bytes"])
        for line in verdict_lines:
            print(f"[SCALE] {line}")

        if present or unknown:
            raise RuntimeError(
                f"[SCALE] verification failed: {present} sampled version(s) "
                f"still exist and {unknown} could not be determined. An "
                f"undetermined result is NOT a success -- a forbidden "
                f"HeadObject returns Code='403', not 'AccessDenied', so "
                f"counting errors as 404s would score a permissions failure "
                f"as a perfect reclaim. Refusing to report a clean pass.")

        if verdict_fatal:
            raise RuntimeError("[SCALE] " + "; ".join(verdict_fatal))

        # The mirror-image check, and the one that would catch a WRONG
        # reachability computation: sampled reachable data files must still
        # exist. Cheap, direct, and it tests the property that actually
        # matters, unlike a count(*) that a metadata-only plan can satisfy
        # without touching a single data file.
        live = spark.sql(
            f"SELECT file_path FROM {T}.all_data_files").limit(n_check)
        lost = []
        for r in live.collect():
            try:
                s3.head_object(Bucket=BUCKET, Key=object_key(r["file_path"]))
            except ClientError as exc:
                err = (exc.response.get("Error", {}) or {}).get("Code")
                if head_verdict((exc.response.get("ResponseMetadata") or {})
                                .get("HTTPStatusCode"), err) != "present":
                    lost.append((object_key(r["file_path"]), err))
        print(f"[SCALE] VERIFY live sample n={n_check}: "
              f"unreadable={len(lost)} (MUST be 0)")
        if lost:
            raise RuntimeError(
                f"[SCALE] {len(lost)} REACHABLE data file(s) are no longer "
                f"readable, e.g. {lost[:3]}. The reachability computation was "
                f"wrong and live data has been deleted. Do not run again; "
                f"restore from Account A before anything else.")

        # Metadata must still resolve. A cheap read that proves the manifests
        # parse and the file list is intact.
        after = spark.sql(f"SELECT count(*) c FROM {T}.all_data_files") \
            .collect()[0]["c"]
        print(f"[SCALE] POST-CLEANUP all_data_files={after} (was {n_data})")
        if after != n_data:
            raise RuntimeError(
                f"[SCALE] the metadata's data-file count changed from {n_data} "
                f"to {after} across a cleanup that writes no metadata")

        if DEEP:
            # OFF BY DEFAULT, and the default is a cost decision stated rather
            # than hidden. count(*) is metadata-resolvable on a
            # copy-on-write table with no delete files, in which case these are
            # nearly free -- but the moment the table has delete files each one
            # becomes a full scan of that snapshot, so up to ~30 reads of a
            # petabyte. The sampled head_object checks above already prove that
            # live files exist; this proves they still PARSE.
            rows = spark.sql(f"SELECT count(*) c FROM {T}").collect()[0]["c"]
            print(f"[SCALE] DEEP read: rows={rows}")
            for sid in snap_ids:
                r = spark.sql(f"SELECT count(*) c FROM {T} "
                              f"VERSION AS OF {sid}").collect()[0]["c"]
                print(f"[SCALE] DEEP time travel {sid}: rows={r} OK")
        else:
            print(f"[SCALE] DEEP verification skipped (verify_deep=false). "
                  f"{len(snap_ids)} retained snapshot(s) were NOT read back. "
                  f"Set verify_deep=true to scan them; on a table with delete "
                  f"files that is one full scan per snapshot.")

        if n_failed or requested != agg["versions"]:
            raise RuntimeError(
                f"[SCALE] {n_failed} delete(s) failed (e.g. {failures[:3]}) "
                f"and {agg['versions'] - requested} candidate(s) were never "
                f"sent. Raising so the run is not recorded as a clean reclaim.")

    print("[SCALE] DONE")


if __name__ == "__main__":
    main()
