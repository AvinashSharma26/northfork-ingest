# Northfork member ingest and merge

Ingests Veridian member and claim exports, merges them into one golden record per member, and serves them to care-management agents. Python, FastAPI, Postgres. All data is synthetic.

Live: https://northfork-ingest.vercel.app/status (API docs at `/docs`), on Vercel with Neon Postgres.

## Run

```sh
pip install -r requirements-dev.txt
python -m pytest                       # SQLite; set TEST_DATABASE_URL to run on Postgres

export API_KEYS="northfork:admin:change-me-admin-key,northfork:agent:change-me-agent-key"
SEED_DIR=data uvicorn --factory app.main:create_app --no-access-log
```

Docker: `docker build -t northfork-ingest . && docker run -p 8000:8000 -e API_KEYS -e SEED_DIR=data northfork-ingest`

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | Postgres URL. Defaults to local SQLite |
| `ID_SECRET` | Key for opaque member IDs. Required when `APP_ENV=production`; keep it stable |
| `API_KEYS` | `tenant:role:key`, comma separated. Role is `agent` (read) or `admin` |
| `YEAR_END_WEIGHTING` | `off` disables the year-end gap weighting. Default `on` |
| `GAP_WEIGHT`, `GAP_WEIGHT_YEAR_END` | Risk points per open gap. Defaults 1 and 3 |
| `SEED_DIR` | Optional folder to ingest at startup (safe to repeat) |

Vercel: import the repo, attach a Postgres database, and set the variables above with `APP_ENV=production` and `SEED_DIR=data`.

## API

Send `Authorization: Bearer <key>`. Interactive docs are at `/docs`.

| Endpoint | Use |
|---|---|
| `GET /healthz`, `/readyz`, `/status`, `/metrics` | Public; totals only |
| `POST /v1/ingest/members`, `/v1/ingest/claims` | Admin. Accepts a page's `data` plus `source` (and `snapshot_date` for members) |
| `POST /v1/members/lookup` | By `source` and `mbr_id` |
| `POST /v1/members/search` | By name, gap, care manager, contactable |
| `GET /v1/members/{id}`, `/{id}/history` | By opaque ID; history lists changed field names, not values |
| `GET /v1/worklist` | Ranked members with open gaps |
| `GET /v1/worklist/today` | Today's 20 to call first; `?as_of=YYYY-MM-DD` previews another date |
| `GET /v1/admin/review-queue`, `/v1/admin/dead-letters`, `POST .../retry` | Admin |

Lookup and search use POST so that member identifiers stay out of URLs. To pull from the live API: `SOURCE_TOKEN=... python -m app.cli pull <base-url>`.

## Merge rules

A golden record is a pure function of the set of records received, so arrival order cannot matter.

- **Identity:** `tenant + source + mbr_id`. An exact resend is a no-op.
- **Linking sources:** only on full DOB + normalised name + phone or address. Name + birth year only creates a review suggestion. Two IDs from one source are never merged.
- **Which value wins:** newest event time in UTC, using `updated_at` if present, otherwise `snapshot_date`. Missing times lose; ties break on source, then content hash. Blank values do not erase known ones.
- **Last contact:** time and outcome move together, by contact time.
- **Opt-out and death:** sticky from any source. These members are not contactable and their phone is withheld. Deceased members show no open gaps.
- **Gaps:** a `closes_gap` claim for the same measure and measure year closes the gap. Denied or reversed claims do not.
- **Worklist order:** no appointment in the next 14 days, more open gaps, higher risk, longest since contact, then ID.

## Today's 20

`score = risk_score + weight x open gaps`. The weight is 1, rising to 3 when fewer than 30 days remain before 31 December (Northfork local date). It needs its own score because `/v1/worklist` already sorts by gap count first, so extra gap weight could not change that order. Exclusions match the worklist, and members with an appointment in the next 14 days go last. `/v1/worklist` is unchanged.

To roll back, set `YEAR_END_WEIGHTING=off` and redeploy, or revert the commit. There is no schema change.

## Data issues found

- Only `birth_year` is supplied: no DOB, address or source field. The agreed cross-source match therefore cannot fire on these files. It is built and tested with constructed records.
- 112 members, 112 unique IDs, but only 73 phone numbers, and several repeated names with different birth years. Matching on phone or name would create false merges.
- Opt-out has eight spellings. 14 members are opted out; 20 are blank, treated as contactable and flagged `opt_out_unknown`.
- 24 contact times use `-05:00` or `-06:00`. Two are later than the snapshot date.
- 3 deceased members still list open gaps. 4 open gaps are closed by later claims.
- 13 men have an open BCS-E gap, and 29 members with that gap turn 75 or older in 2026. Kept, with men flagged `bcs_sex_review`; eligibility is a clinical decision.
- No appointment or claim-status field exists. Both rules are ready for `next_appointment_at` and `status`.

## Assumptions to confirm

- Hector: blank opt-out means contactable; claim status values; appointment field name; BCS-E eligibility.
- Hector: the measure year ends on 31 December (at kickoff he said five weeks were left), and the 1 and 3 weights.
- Lucas: how a member opts back in (currently impossible by design); which PHI fields agents may see.

## What I cut

- Page checkpoints: replay is a no-op, so a failed pull restarts at page 1.
- Postgres row-level security: tenancy is enforced in every query and primary key, and tested.
- Per-user login and sessions: API keys per tenant and role only.
- A 5M-record load test. Lookup p95 was about 7 ms with 112 members on local Postgres, which does not prove the 200 ms target at scale.

## Architecture note: 5M records per tenant

**Ingest.** Pullers write each raw page to object storage and put a pointer on a queue (SQS or Kafka), partitioned by tenant and a hash of the source ID. Workers validate and upsert in batches, then emit changed identities to a second queue that rebuilds golden records. Delivery can be at-least-once because every step is idempotent. After repeated failures a message goes to the dead-letter queue.

**Backpressure.** Workers pull at their own pace. When queue age or database latency passes a limit, pullers slow down; the source keeps the data, so nothing is lost. Per-tenant concurrency caps stop one tenant's full re-export from starving the others. Urgent changes, such as opt-outs and deaths, get a priority queue.

**Rebuilds.** Today one lock per tenant serialises writes and queries run per member. At scale, lock per match cluster and work in sets.

**Serving.** Lookup is an indexed read of a precomputed row, so it should stay fast as data grows. Partition by tenant, add read replicas, and cache only if measurements require it.

**What Postgres gives up.** Writes scale up on one primary, not out, so very large tenants eventually need sharding. Fuzzy name search is weaker than a search engine's. Replicas add seconds of lag, within the agreed few minutes. In return we get transactions across raw, golden and audit rows, one system to run, and a low bill.

## AI usage

- **Tools and use:** Claude wrote the code, tests and this README from the brief and my kickoff chat, and ran the tests on SQLite and Postgres.
- **AI output I rejected, and how I noticed:** _TODO: Avinash to complete_
- **What I did myself:** _TODO: Avinash to complete_
