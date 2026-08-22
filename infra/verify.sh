#!/usr/bin/env bash
#
# Verify a deployed cross-Region + cross-account Iceberg replication setup.
#
# READ-ONLY. Every command here is a list/get/head. This script creates nothing,
# modifies nothing, deletes nothing. Safe to run against production.
#
# It answers eight questions, in the order a skeptic should ask them:
#
#   0. Do our credentials resolve to the accounts we NAMED?  <-- assert, don't assume
#   1. Is the plumbing configured at all?        (versioning, CRR, RTC, ownership)
#   2. Is the MRAP actually spanning two accounts in two Regions?
#   3. Is traffic routable to both members?      (dials at 100)
#   4. Did the objects really land in Region 2?  (byte-identical, COMPLETED)
#   5. Does Account B OWN the replicas?          (canonical ID, not just "COMPLETED")
#   6. Is the Iceberg table readable from Region 2 at the same snapshot?
#   7. Is the secondary catalog pointer CURRENT?  <-- the one that fails silently
#
# Usage:
#   LAYOUT=cfn    ACCOUNT_A=<12-digit> ACCOUNT_B=<12-digit> ./verify.sh
#   LAYOUT=setup  ACCOUNT_A=<12-digit> ACCOUNT_B=<12-digit> ./verify.sh
#
# LAYOUT picks which deployment you are verifying, because the two builds in this
# repo are NOT the same topology and a script that assumes one reports nonsense
# against the other:
#
#   cfn   (default) — infra/cfn/. ONE bucket in Account A, ONE MRAP whose two
#         members are A's bucket and B's replica bucket. The second copy lives
#         cross-account. There is no same-account second-Region bucket, so the
#         same-account checks below are structurally inapplicable and are
#         reported as N/A rather than SKIP -- a missing thing that was never
#         meant to exist is not an unverified thing.
#   setup — infra/setup.sh, the original imperative build. TWO buckets in
#         Account A (us-east-1 + us-east-2) plus a separate cross-account MRAP
#         and replica, i.e. three copies and two MRAPs.
#
# Optional overrides:
#   PROJECT_NAME (cfn) / PREFIX (setup), MRAP_NAME, MRAP_XACCT_NAME, R1, R2,
#   DB, DB_B, TABLE
#
# Exit code 0 = every check passed. Non-zero = at least one FAIL.
#
# Anything in Account B -- replica ownership, and under LAYOUT=cfn the replica
# contents and B's catalog pointer -- needs credentials in Account B. Without
# them the script SKIPS those checks loudly rather than assuming they passed:
#   AWS_PROFILE_B=<profile-with-account-b-read> ACCOUNT_A=… ACCOUNT_B=… ./verify.sh
#
# Under LAYOUT=cfn that is not a nice-to-have. The pointer comparison is the
# check that catches the silent-stale-data failure, and in the cfn topology the
# second pointer lives in Account B, so WITHOUT AWS_PROFILE_B this script cannot
# tell a healthy deployment from one serving stale answers.

set -uo pipefail

# NO APOSTROPHES IN THESE MESSAGES. They used to read "Account A's 12-digit id",
# and the two apostrophes -- one per line -- paired with each other, so bash read
# both lines as ONE statement. Measured: with ACCOUNT_A unset the error text ran
# on into line 56's source, and with ACCOUNT_A set but ACCOUNT_B unset the script
# got as far as line 71 and died with a bare `ACCOUNT_B: unbound variable`. The
# ACCOUNT_B guard was never executing at all. shellcheck SC1011 flags it as a
# warning; `bash -n` does not, because the result is still valid syntax.
ACCOUNT_A="${ACCOUNT_A:?set ACCOUNT_A to the 12-digit id of Account A}"
ACCOUNT_B="${ACCOUNT_B:?set ACCOUNT_B to the 12-digit id of Account B}"
LAYOUT="${LAYOUT:-cfn}"
R1="${R1:-us-east-1}"          # Account A, primary
R2="${R2:-us-east-2}"          # secondary / Account B
MRAP_CONTROL_REGION=us-west-2  # MRAP control plane is us-west-2 only

case "$LAYOUT" in
  cfn)
    # Must match the CFN templates' ProjectName parameter (default iceberg-mrap).
    PROJECT_NAME="${PROJECT_NAME:-iceberg-mrap}"
    PREFIX="$PROJECT_NAME"
    MRAP_NAME="${MRAP_NAME:-${PROJECT_NAME}-${ACCOUNT_A}}"
    MRAP_XACCT_NAME="${MRAP_XACCT_NAME:-}"      # cfn builds only one MRAP
    B1="${PROJECT_NAME}-${ACCOUNT_A}-${R1}"
    B2=""                                        # no same-account second Region
    B_REPLICA="${PROJECT_NAME}-replica-${ACCOUNT_B}-${R2}"
    # The templates derive database names by replacing '-' with '_'.
    DB="${DB:-$(printf '%s_primary' "${PROJECT_NAME//-/_}")}"
    DB_B="${DB_B:-$(printf '%s_reader' "${PROJECT_NAME//-/_}")}"
    TABLE="${TABLE:-transactions}"
    XACCT_TABLE="$TABLE"
    ;;
  setup)
    PREFIX="${PREFIX:-iceberg-mrap-poc}"
    MRAP_NAME="${MRAP_NAME:-iceberg-mrap-poc}"
    MRAP_XACCT_NAME="${MRAP_XACCT_NAME:-iceberg-mrap-poc-xacct}"
    B1="${PREFIX}-${ACCOUNT_A}-use1"
    B2="${PREFIX}-${ACCOUNT_A}-use2"
    B_REPLICA="${PREFIX}-xacct-${ACCOUNT_B}-use2"
    DB="${DB:-iceberg_mrap_poc}"
    DB_B="${DB_B:-$DB}"
    TABLE="${TABLE:-transactions_replicated}"
    XACCT_TABLE="${XACCT_TABLE:-transactions_xacct}"
    ;;
  *)
    printf 'LAYOUT must be "cfn" or "setup", got "%s"\n' "$LAYOUT" >&2
    exit 2
    ;;
esac

R2_SAME_ACCT="${R2_SAME_ACCT:-$R2}"   # A's own secondary bucket Region (setup only)

pass=0; fail=0; skip=0
# `pass=$((pass+1))`, NOT `((pass++))`. The counters must be incremented by an
# ASSIGNMENT, because assignment always exits 0 while `((pass++))` exits 1 when
# pass is 0 (it returns the pre-increment value). Every check below is written
# `cond && ok "…" || no "…"`, so an `ok` that returned nonzero would run the `||`
# branch too and report the same check as both PASS and FAIL -- and only for the
# FIRST passing check, which is exactly the kind of bug that hides. shellcheck
# SC2015 flags that shape on every one of those lines; it is safe here only
# because of this line, so do not "tidy" these into ((...)).
ok()   { printf '  \033[32mPASS\033[0m  %s\n' "$*"; pass=$((pass+1)); }
no()   { printf '  \033[31mFAIL\033[0m  %s\n' "$*"; fail=$((fail+1)); }
sk()   { printf '  \033[33mSKIP\033[0m  %s\n' "$*"; skip=$((skip+1)); }
# N/A is deliberately NOT counted as a skip. A skip means "this could have been
# checked and was not" and must dent your confidence; N/A means "this layout has
# no such resource by design" and must not.
na()   { printf '  \033[90mN/A \033[0m  %s\n' "$*"; }
info() { printf '        %s\n' "$*"; }
head_() { printf '\n\033[1m%s\033[0m\n' "$*"; }

printf '\033[1mVerifying %s\033[0m  (read-only, LAYOUT=%s)\n' "$PREFIX" "$LAYOUT"
info "Account A=$ACCOUNT_A ($R1)   Account B=$ACCOUNT_B ($R2)"
[[ "$LAYOUT" == cfn ]] && info "one bucket in A, one MRAP, replica cross-account in B"

# --------------------------------------------------------------------------
# Assert WHICH account each credential set actually resolves to, before using
# either. Do not skip this and do not assume.
#
# The trap: AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY in the environment take
# PRECEDENCE OVER AWS_PROFILE. Verified, not assumed:
#
#   AWS_ACCESS_KEY_ID=<account-A-key> AWS_PROFILE=default aws sts get-caller-identity
#   -> arn:aws:iam::<ACCOUNT_A>:user/…      (the profile is silently ignored)
#
# So if you export Account A's keys and then set AWS_PROFILE_B, every
# "Account B" check below runs AS ACCOUNT A. It does not error -- it queries the
# wrong account and, because Account A can see its own MRAP and its own catalog,
# some of those checks can even PASS. That is the worst failure mode a
# verification script has: confidently green while measuring nothing.
head_ "0. Credentials: are we actually talking to the accounts we claim?"

whoami_a=$(aws sts get-caller-identity --query Account --output text 2>/dev/null)
if [[ -z "$whoami_a" ]]; then
  no "default credentials resolve to no account -- nothing below is meaningful"
  exit 1
elif [[ "$whoami_a" == "$ACCOUNT_A" ]]; then
  ok "primary credentials are Account A ($ACCOUNT_A)"
else
  no "primary credentials are account $whoami_a, but ACCOUNT_A=$ACCOUNT_A"
  info "Every Account A check below would inspect the WRONG account. Refusing."
  exit 1
fi

# Every Account B call goes through this wrapper, never through a bare
# `AWS_PROFILE=… aws`. It strips any inline credentials from the environment
# first, so the profile is actually honoured rather than silently overridden.
b_aws() { env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
              AWS_PROFILE="$AWS_PROFILE_B" aws "$@"; }

if [[ -n "${AWS_PROFILE_B:-}" ]]; then
  whoami_b=$(b_aws sts get-caller-identity --query Account --output text 2>/dev/null)
  if [[ "$whoami_b" == "$ACCOUNT_B" ]]; then
    ok "AWS_PROFILE_B=$AWS_PROFILE_B resolves to Account B ($ACCOUNT_B)"
    [[ -n "${AWS_ACCESS_KEY_ID:-}" ]] && \
      info "(inline credentials present for A; stripped from every B call)"
  elif [[ -z "$whoami_b" ]]; then
    no "AWS_PROFILE_B=$AWS_PROFILE_B resolves to no account"
    info "Unsetting it so the checks below SKIP loudly instead of lying."
    unset AWS_PROFILE_B
  else
    no "AWS_PROFILE_B=$AWS_PROFILE_B resolves to account $whoami_b, not $ACCOUNT_B"
    info "Even with inline credentials stripped, that profile is not Account B."
    info "Unsetting AWS_PROFILE_B so the checks below SKIP instead of lying."
    unset AWS_PROFILE_B
  fi
else
  sk "no AWS_PROFILE_B -- Account B checks will be skipped"
  [[ "$LAYOUT" == cfn ]] && info "Under LAYOUT=cfn that leaves the replica and its pointer unverified."
fi

# --------------------------------------------------------------------------
head_ "1. Plumbing: versioning, CRR rule, RTC, ownership transfer"

# EXISTENCE FIRST. Every check below sends 2>/dev/null, which collapses "this
# bucket does not exist" into the same output as "it exists and lacks the
# setting". Measured: running with the DOCUMENTED DEFAULT PROJECT_NAME against
# this account hit an empty, unmanaged leftover bucket named
# iceberg-mrap-<acct>-us-east-1 -- versioning Enabled, no replication -- and the
# script reported "PASS versioning Enabled" then "FAIL no replication
# configuration". Both lines were true about that bucket and both were answers
# about the wrong deployment. A name that resolves to the wrong resource is
# worse than a name that resolves to nothing.
for b in "$B1" ${B2:+"$B2"}; do
  if ! aws s3api head-bucket --bucket "$b" >/dev/null 2>&1; then
    no "bucket $b does not exist (or is not readable with these credentials)"
    info "Is PROJECT_NAME right? It defaults to 'iceberg-mrap' and must match the"
    info "CFN ProjectName parameter. Every check below is about THIS bucket name."
    continue
  fi
  v=$(aws s3api get-bucket-versioning --bucket "$b" --query Status --output text 2>/dev/null)
  [[ "$v" == "Enabled" ]] && ok "versioning Enabled on $b" \
    || no "versioning on $b is '${v:-absent}' -- CRR REQUIRES Enabled"
done

# Distinguish the three outcomes the old single 2>/dev/null merged into one:
# bucket absent, bucket present with no rule, bucket present with rules.
repl_err=$(aws s3api get-bucket-replication --bucket "$B1" 2>&1 >/dev/null)
repl=$(aws s3api get-bucket-replication --bucket "$B1" 2>/dev/null)
if [[ -z "$repl" ]] && grep -q "NoSuchBucket\|does not exist" <<<"$repl_err"; then
  no "cannot check replication: bucket $B1 does not exist"
elif [[ -z "$repl" ]]; then
  no "no replication configuration on $B1 (the bucket exists; the rule is missing)"
else
  n=$(jq '.ReplicationConfiguration.Rules | length' <<<"$repl")
  ok "$n replication rule(s) on $B1"
  # Empty prefix matters: Iceberg needs metadata/ replicated, not just data/.
  bad=$(jq -r '.ReplicationConfiguration.Rules[]
        | select((.Filter.Prefix // "") != "") | .ID' <<<"$repl")
  [[ -z "$bad" ]] && ok "every rule has an empty prefix (data/ AND metadata/ replicate)" \
    || no "rule(s) [$bad] filter on a prefix -- Iceberg metadata may not replicate"

  jq -r '.ReplicationConfiguration.Rules[]
        | "\(.ID)\t\(.Status)\t\(.Destination.Bucket)\t\(.Destination.ReplicationTime.Status // "-")\t\(.Destination.AccessControlTranslation.Owner // "-")"' \
        <<<"$repl" | while IFS=$'\t' read -r id st dest rtc own; do
    info "rule $id: $st -> ${dest##*:::}  RTC=$rtc  ownership=$own"
  done

  # The cross-account rule is the one that must transfer ownership.
  xa=$(jq -r --arg b "$B_REPLICA" '.ReplicationConfiguration.Rules[]
        | select(.Destination.Bucket == "arn:aws:s3:::\($b)")
        | .Destination.AccessControlTranslation.Owner // "MISSING"' <<<"$repl")
  if [[ "$xa" == "Destination" ]]; then
    ok "cross-account rule sets AccessControlTranslation=Destination"
  elif [[ "$xa" == "MISSING" ]]; then
    no "cross-account rule does NOT transfer ownership -- B cannot read its own replicas"
  else
    sk "no rule targets $B_REPLICA (cross-account hop not configured?)"
  fi
fi

# --------------------------------------------------------------------------
head_ "2. MRAP membership: two accounts, two Regions"

for m in "$MRAP_NAME" ${MRAP_XACCT_NAME:+"$MRAP_XACCT_NAME"}; do
  d=$(aws s3control get-multi-region-access-point --account-id "$ACCOUNT_A" \
        --region "$MRAP_CONTROL_REGION" --name "$m" 2>/dev/null)
  if [[ -z "$d" ]]; then sk "MRAP $m not found"; continue; fi
  st=$(jq -r '.AccessPoint.Status' <<<"$d")
  [[ "$st" == "READY" ]] && ok "MRAP $m is READY" || no "MRAP $m status=$st"
  jq -r '.AccessPoint.Regions[] | "\(.Region)\t\(.Bucket)\t\(.BucketAccountId)"' <<<"$d" \
    | while IFS=$'\t' read -r r bkt acct; do
        tag=$([[ "$acct" == "$ACCOUNT_B" ]] && echo "Account B" || echo "Account A")
        info "$m member: $r  $bkt  ($tag)"
      done
  # A MRAP takes only ONE bucket per Region. Two accounts therefore force two Regions.
  nacct=$(jq -r '[.AccessPoint.Regions[].BucketAccountId] | unique | length' <<<"$d")
  nreg=$(jq -r '[.AccessPoint.Regions[].Region] | unique | length' <<<"$d")
  # Which MRAP must span two accounts differs by layout: under `setup` it is the
  # separate -xacct one (MRAP_NAME there is same-account, two Regions), while
  # under `cfn` there is only one MRAP and it IS the cross-account one.
  if [[ "$LAYOUT" == cfn ]]; then xacct_mrap="$MRAP_NAME"; else xacct_mrap="$MRAP_XACCT_NAME"; fi
  if [[ "$m" == "$xacct_mrap" ]]; then
    [[ "$nacct" == 2 ]] && ok "$m spans 2 accounts" || no "$m spans $nacct account(s), expected 2"
    [[ "$nreg"  == 2 ]] && ok "$m spans 2 Regions"  || no "$m spans $nreg Region(s), expected 2"
  fi
done

# --------------------------------------------------------------------------
head_ "3. Traffic dials: is every member routable?"

# NOTE the ${BRACES} around ACCOUNT_A below. In zsh, "$ACCOUNT_A:a" is a history
# modifier meaning "absolute path", so the unbraced form silently rewrites the ARN
# into a local filesystem path and the API returns a bare "InvalidRequest" that
# names nothing. Cost real debugging time. Braces are not optional here.
for m in "$MRAP_NAME" ${MRAP_XACCT_NAME:+"$MRAP_XACCT_NAME"}; do
  alias_=$(aws s3control get-multi-region-access-point \
             --account-id "$ACCOUNT_A" --region "$MRAP_CONTROL_REGION" --name "$m" \
             --query 'AccessPoint.Alias' --output text 2>/dev/null)
  [[ -z "$alias_" || "$alias_" == "None" ]] && continue
  # The Alias already ends in ".mrap" -- do not append it again.
  arn="arn:aws:s3::${ACCOUNT_A}:accesspoint/${alias_}"
  routes=$(aws s3control get-multi-region-access-point-routes \
             --account-id "$ACCOUNT_A" --region "$MRAP_CONTROL_REGION" --mrap "$arn" 2>/dev/null)
  [[ -z "$routes" ]] && { sk "could not read routes for $m"; continue; }
  zero=$(jq -r '.Routes[] | select(.TrafficDialPercentage == 0) | .Bucket' <<<"$routes")
  if [[ -z "$zero" ]]; then
    ok "$m: all members dialled to 100 (no bucket dialled out)"
  else
    no "$m: dialled OUT to 0 -> $zero  (left over from a failover drill?)"
  fi
done

# --------------------------------------------------------------------------
head_ "4. Did the objects actually replicate?"

# The correct test is DIRECTIONAL: every live object in the source must exist,
# byte-identical, in the destination. It is NOT set equality.
#
# The destination legitimately holds MORE objects than the source, because
# DeleteMarkerReplication is Disabled (the default, and the safer choice): when
# expire_snapshots deletes an expired data file in the source, that delete is not
# propagated, so the destination keeps the file. Those extras are unreferenced by
# the current snapshot, so no reader sees them -- they cost storage, not
# correctness. An earlier version of this script compared the two sets for
# equality and reported a FAIL on a perfectly healthy setup.
list1=$(aws s3api list-objects-v2 --bucket "$B1" --prefix "$TABLE/" \
          --query 'Contents[].[Key,Size]' --output text 2>/dev/null | sort)
# Where the destination copy lives, and therefore who can list it, differs by
# layout. Under `setup` it is A's own second-Region bucket, listable with A's
# credentials. Under `cfn` the only destination is B's bucket, so this comparison
# REQUIRES AWS_PROFILE_B -- there is no same-account copy to fall back on.
if [[ -n "$B2" ]]; then
  DEST_BUCKET="$B2"; DEST_LABEL="$R2_SAME_ACCT"; dest_aws=(aws)
elif [[ -n "${AWS_PROFILE_B:-}" ]]; then
  DEST_BUCKET="$B_REPLICA"; DEST_LABEL="Account B/$R2"
  dest_aws=(b_aws)
else
  DEST_BUCKET=""; DEST_LABEL="Account B/$R2"; dest_aws=(aws)
fi

if [[ -z "$DEST_BUCKET" ]]; then
  list2=""
else
  list2=$("${dest_aws[@]}" s3api list-objects-v2 --bucket "$DEST_BUCKET" --prefix "$TABLE/" \
            --query 'Contents[].[Key,Size]' --output text 2>/dev/null | sort)
fi
# Only the SOURCE count is reported. A destination count is deliberately not
# compared: the replica legitimately holds MORE objects than the source
# (DeleteMarkerReplication is Disabled, so expired files linger), so an equality
# check on counts would fail on a healthy setup. `comm` on key+size below is the
# real comparison -- every source object must be present byte-identical, and
# extras are reported as info.
n1=$(grep -c . <<<"$list1")
if [[ -z "$DEST_BUCKET" ]]; then
  sk "cannot compare source to destination -- the only replica is in Account B (set AWS_PROFILE_B)"
  info "This is the check that proves the bytes arrived. Unset, you are verifying nothing."
elif [[ -z "$list1" ]]; then
  sk "no objects under $TABLE/ in $B1 -- has the write job run?"
else
  missing=$(comm -23 <(echo "$list1") <(echo "$list2"))
  if [[ -z "$missing" ]]; then
    ok "all $n1 live source objects present byte-identical in $DEST_LABEL"
  else
    no "$(grep -c . <<<"$missing") source object(s) MISSING or size-mismatched in $DEST_LABEL"
    sed 's/^/          /' <<<"$missing"
  fi
  # Extras are informational, not a failure -- but say so, because unbounded
  # growth here is a real cost leak worth knowing about.
  extra=$(comm -13 <(echo "$list1") <(echo "$list2"))
  if [[ -n "$extra" ]]; then
    info "$(grep -c . <<<"$extra") extra object(s) in $DEST_LABEL -- expected:"
    info "DeleteMarkerReplication is Disabled, so expired files are not deleted there."
    info "These are orphans: unreferenced by the current snapshot, so harmless to"
    info "readers, but they accrue storage cost. Use remove_orphan_files to clear."
  fi
fi

# ReplicationStatus on the newest source object. COMPLETED is necessary but NOT
# sufficient -- it says "S3 copied bytes", not "Account B can read them".
newest=$(aws s3api list-objects-v2 --bucket "$B1" --prefix "$TABLE/" \
           --query 'reverse(sort_by(Contents,&LastModified))[0].Key' --output text 2>/dev/null)
if [[ -n "$newest" && "$newest" != "None" ]]; then
  rs=$(aws s3api head-object --bucket "$B1" --key "$newest" \
         --query ReplicationStatus --output text 2>/dev/null)
  [[ "$rs" == "COMPLETED" ]] && ok "newest object ReplicationStatus=COMPLETED" \
    || no "newest object ReplicationStatus=${rs:-none}  ($newest)"
fi

# --------------------------------------------------------------------------
head_ "5. Does Account B OWN the replicas? (the check people skip)"

if [[ -n "${AWS_PROFILE_B:-}" ]]; then
  # Scoped to "$TABLE/", NOT to Contents[0] of the whole bucket. The first time
  # this check ran with real Account B credentials it sampled the
  # alphabetically-first key, which was a leftover probe fixture
  # (cap_add/metadata/00000-….metadata.json) -- so it would have reported
  # "ownership transferred" about an object that is not the subject under test,
  # and a table whose replicas were owned by A could still have passed.
  canon_b=$(b_aws s3api list-buckets --query 'Owner.ID' --output text 2>/dev/null)
  # `--fetch-owner` is required: list-objects-v2 omits Owner without it, and
  # an absent Owner.ID collapses to "" -- which would then match an unreadable
  # canonical ID and PASS on ""=="". Both sides are validated before comparing.
  owners=$(b_aws s3api list-objects-v2 --bucket "$B_REPLICA" --prefix "$TABLE/" \
             --fetch-owner --query 'Contents[].Owner.ID' --output text 2>/dev/null \
             | tr '\t' '\n' | sed '/^$/d;/^None$/d' | sort -u)
  # `/^None$/d` is not cosmetic. `--output text` prints the literal string
  # "None" when the query matches nothing, so without it $owners is non-empty,
  # the "no objects" branch is skipped, and a prefix that simply does not exist
  # is reported as "ownership transfer did NOT happen" -- a true FAIL naming an
  # entirely wrong cause. Caught by running the check against a bogus TABLE.
  # awk sums the pages. --query is applied PER PAGE under the CLI's automatic
  # pagination, so `length(Contents || [])` emits one number per page and this
  # would render as "all 1000\n143 replica object(s) owned by ..." on any prefix
  # over the 1000-key page cap. Measured in infra/teardown.sh on 2026-08-17
  # against a bucket holding 1100 versions: the count came back "940\n160".
  # $owners above is unaffected -- it concatenates every page and sorts -u, so
  # the ownership COMPARISON was always pagination-safe; only the number quoted
  # in the PASS line was not. This repo has already shipped one claim inflated
  # 1000x by a page-size assumption, so a count inside a PASS is not cosmetic.
  n_obj=$(b_aws s3api list-objects-v2 --bucket "$B_REPLICA" --prefix "$TABLE/" \
            --query 'length(Contents || `[]`)' --output text 2>/dev/null \
            | awk '{s+=$1} END{print s+0}')
  if [[ ${#canon_b} -ne 64 ]]; then
    no "could not read Account B's canonical ID -- ownership NOT established"
    info "An empty value here would compare equal to an empty owner and PASS."
  elif [[ -z "$owners" ]]; then
    no "no objects under $TABLE/ in $B_REPLICA -- nothing to check ownership on"
  elif [[ "$owners" == "$canon_b" ]]; then
    # One distinct owner across the whole prefix, and it is B's. Any object
    # still owned by A would add a second line and fail this string compare.
    ok "all $n_obj replica object(s) under $TABLE/ owned by Account B's canonical ID"
  else
    no "replica owner canonical ID != Account B's -- ownership transfer did NOT happen"
    info "distinct owner(s) found: $(printf '%s' "$owners" | tr '\n' ' ')"
    info "Account B:               $canon_b"
  fi
else
  sk "ownership NOT verified -- needs Account B credentials (set AWS_PROFILE_B)"
  info "This is the check that distinguishes 'bytes copied' from 'B can read them'."
  info "It is a SKIP, not an N/A: the check is fully implemented and only needs a"
  info "profile. Confirm the credentials are really unavailable before quoting it --"
  info "a SKIP records 'not run', which is not the same as 'cannot be run'."
fi

# --------------------------------------------------------------------------
head_ "6+7. Catalog pointers: is the secondary Region serving CURRENT data?"

# THE SILENT FAILURE. CRR replicates S3 objects; it does NOT replicate the Glue
# catalog pointer. A stale pointer in the secondary returns OLD DATA WITH NO
# ERROR while every replication metric reports healthy.
#
# WHICH catalog holds the second pointer is layout-dependent, and getting it
# wrong makes this check useless in the quietest possible way: querying A's
# us-east-2 catalog under LAYOUT=cfn returns "not registered", which this script
# would report as a SKIP -- so a genuinely stale deployment would produce no FAIL.
p1=$(aws glue get-table --region "$R1" --database-name "$DB" --name "$TABLE" \
       --query 'Table.Parameters.metadata_location' --output text 2>/dev/null)

if [[ -n "$B2" ]]; then
  # setup layout: the failover catalog is Account A's, in its second Region.
  p2_label="$R2_SAME_ACCT"
  p2=$(aws glue get-table --region "$R2_SAME_ACCT" --database-name "$DB" --name "$TABLE" \
         --query 'Table.Parameters.metadata_location' --output text 2>/dev/null)
elif [[ -n "${AWS_PROFILE_B:-}" ]]; then
  # cfn layout: the failover catalog is Account B's, maintained by PointerSync.
  p2_label="Account B/$R2 ($DB_B)"
  p2=$(b_aws glue get-table --region "$R2" \
         --database-name "$DB_B" --name "$TABLE" \
         --query 'Table.Parameters.metadata_location' --output text 2>/dev/null)
else
  p2_label=""; p2=""
fi

# COMPARE THE METADATA FILENAME, NOT THE WHOLE URI. The two pointers are
# SUPPOSED to differ in their prefix, and an equality test on the full string
# reports a false FAIL on a perfectly healthy deployment (it did, before this
# comment existed):
#
#   A: s3://arn:aws:s3::<A>:accesspoint:<alias>.mrap/transactions/metadata/00001-<uuid>.metadata.json
#   B: s3://<b-replica-bucket>/transactions/metadata/00001-<uuid>.metadata.json
#
# B's pointer is bucket-scoped ON PURPOSE, and that is a DR requirement rather
# than an inconsistency: if B's pointer named A's MRAP, resolving B's table would
# depend on an access point owned by Account A -- exactly the account whose loss B
# exists to survive. The paths INSIDE the metadata stay MRAP-scoped, so the table
# remains Region-agnostic while the pointer to it does not.
#
# The filename is the right invariant because Iceberg encodes both the version
# counter and a fresh UUID in it, so an equal basename means the same metadata
# version AND the same content lineage.
m1="${p1##*/}"; m2="${p2##*/}"

if [[ -z "$p1" || "$p1" == "None" ]]; then
  sk "table $DB.$TABLE not registered in $R1"
elif [[ -z "$p2_label" ]]; then
  sk "secondary pointer NOT checked -- it lives in Account B (set AWS_PROFILE_B)"
  info "Under LAYOUT=cfn this is THE check for the silent-stale-data failure."
  info "Skipping it means a stale replica and a healthy one look identical here."
elif [[ -z "$p2" || "$p2" == "None" ]]; then
  sk "table $TABLE not registered in $p2_label (no failover catalog yet)"
elif [[ "$m1" == "$m2" ]]; then
  ok "catalog pointers reference the SAME metadata version"
  info "$m1"
  info "primary   $p1"
  info "secondary $p2"
else
  no "catalog pointers DIVERGED -- $p2_label will serve STALE data with no error"
  info "$R1: $m1"
  info "$p2_label: $m2"
  info "fix now:  ./sync_catalog_pointer.sh"
  info "fix for good: deploy infra/cfn/b-destination.yaml, which refreshes the"
  info "pointer from an S3 event. If it is already deployed, this FAIL means the"
  info "PointerSync function is broken -- check its logs and its error alarm."
fi

# Does the pointed-at metadata file actually exist in the secondary? A pointer
# that resolves nowhere fails loudly; one that resolves to an old file fails
# silently. Both are worth catching.
#
# Parse the key out of any of the three forms a metadata_location can take --
# MRAP ARN, plain bucket, or virtual-hosted URL. An earlier version stripped only
# the first two patterns, so a plain s3://bucket/key pointer fell through
# unchanged and head-object was called with the ENTIRE URI as the key. That is a
# FAIL reading "the object is missing" when the object is perfectly fine.
if [[ -n "$p2" && "$p2" != "None" && -n "$DEST_BUCKET" ]]; then
  case "$p2" in
    *.mrap/*)         key="${p2#*.mrap/}" ;;
    *amazonaws.com/*) key="${p2#*amazonaws.com/}" ;;
    s3://*)           rest="${p2#s3://}"; key="${rest#*/}" ;;
    *)                key="$p2" ;;
  esac
  if [[ "$key" == "$p2" ]]; then
    sk "could not parse an S3 key out of the secondary pointer: $p2"
  elif "${dest_aws[@]}" s3api head-object --bucket "$DEST_BUCKET" --key "$key" >/dev/null 2>&1; then
    ok "the metadata file $p2_label points at exists in $DEST_BUCKET"
  else
    no "$p2_label's pointer targets an object NOT present in $DEST_BUCKET"
    info "key: $key"
  fi
fi

# --------------------------------------------------------------------------
head_ "Result"
printf '  %d passed, %d failed, %d skipped\n' "$pass" "$fail" "$skip"
if (( fail > 0 )); then
  printf '\n  \033[31mSomething is wrong. Read the FAIL lines above.\033[0m\n'
elif (( skip > 0 )); then
  printf '\n  \033[33mNo failures, but %d check(s) were skipped -- not the same as passing.\033[0m\n' "$skip"
else
  printf '\n  \033[32mEverything verified.\033[0m\n'
fi
(( fail == 0 ))
