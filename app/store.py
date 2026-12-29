"""Ingest and read paths. Every method takes tenant_id and filters on it."""
import hashlib
import hmac
import json
import threading
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from sqlalchemy import and_, case, delete, func, insert, select, text, update

from . import db
from .merge import Version, build_golden, match_keys
from .normalize import digest, norm_name, validate_claim, validate_member
from .ranking import GapWeights, local_day

STAMP = "%Y-%m-%dT%H:%M:%SZ"
APPOINTMENT_WINDOW = timedelta(days=14)


def utcnow():
    return datetime.now(timezone.utc)


class Store:
    def __init__(self, engine, id_secret, clock=utcnow, weights=None):
        self.engine = engine
        self.secret = id_secret.encode()
        self.clock = clock
        self.weights = weights or GapWeights()
        self._local_lock = threading.Lock()

    # ---------- helpers ----------
    @contextmanager
    def _tenant_write(self, tenant):
        """One transaction, one writer per tenant: a page lands whole or not at all."""
        if self.engine.dialect.name == "postgresql":
            with self.engine.begin() as conn:
                conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:t))"), {"t": tenant})
                yield conn
        else:
            with self._local_lock, self.engine.begin() as conn:
                yield conn

    def _opaque_id(self, tenant, source, mbr_id):
        # Keyed hash: stable on replay, but cannot be reversed by guessing mbr_ids.
        message = json.dumps([tenant, source, mbr_id]).encode()
        return "g_" + hmac.new(self.secret, message, hashlib.sha256).hexdigest()[:32]

    @staticmethod
    def _identity_where(table, tenant, identity):
        return and_(table.c.tenant_id == tenant, table.c.source == identity[0],
                    table.c.mbr_id == identity[1])

    # ---------- ingest ----------
    def ingest(self, tenant, source, kind, records, snapshot_date=None):
        with self._tenant_write(tenant) as conn:
            return self._ingest(conn, tenant, source, kind, records, snapshot_date)

    def _ingest(self, conn, tenant, source, kind, records, snapshot_date):
        result = {"received": len(records), "applied": 0, "unchanged": 0, "dead_lettered": 0}
        table = db.source_records if kind == "member" else db.claims
        touched = set()
        for raw in records:
            try:
                event_time = (validate_member(raw, snapshot_date) if kind == "member"
                              else validate_claim(raw))
            except ValueError as error:
                self._dead_letter(conn, tenant, source, kind, raw, snapshot_date, str(error))
                result["dead_lettered"] += 1
                continue
            identity = (source, raw["mbr_id"])
            key = digest(raw)
            where = and_(self._identity_where(table, tenant, identity),
                         table.c.content_hash == key)
            row = conn.execute(select(table).where(where)).mappings().first()
            values = {"tenant_id": tenant, "source": source, "mbr_id": raw["mbr_id"],
                      "content_hash": key, "payload": json.dumps(raw, ensure_ascii=False)}
            if row is None:
                if kind == "member":
                    values["event_time"] = event_time
                conn.execute(insert(table).values(**values))
            elif kind == "member" and (event_time or "") > (row["event_time"] or ""):
                # Same content seen again in a newer snapshot: it is current again.
                conn.execute(update(table).where(where).values(event_time=event_time))
            else:
                result["unchanged"] += 1
                continue
            result["applied"] += 1
            touched.add(identity)
        self._rebuild(conn, tenant, touched)
        return result

    def _versions(self, conn, tenant, identity):
        table = db.source_records
        rows = conn.execute(select(table).where(self._identity_where(table, tenant, identity)))
        return [Version(r["source"], r["mbr_id"], r["event_time"], r["content_hash"],
                        json.loads(r["payload"])) for r in rows.mappings()]

    def _rebuild(self, conn, tenant, touched):
        """Recompute the golden record of every identity the batch could affect."""
        ident, keys = db.identities, db.match_keys
        todo, old_golden_ids = set(), set()
        for identity in sorted(touched):
            versions = self._versions(conn, tenant, identity)
            if not versions:
                continue  # A claim arrived before its member; applied when the member does.
            todo.add(identity)
            where = self._identity_where(ident, tenant, identity)
            row = conn.execute(select(ident).where(where)).mappings().first()
            if row is None:
                own = self._opaque_id(tenant, *identity)
                conn.execute(insert(ident).values(tenant_id=tenant, source=identity[0],
                                                  mbr_id=identity[1], own_id=own, golden_id=own))
            else:
                old_golden_ids.add(row["golden_id"])
            conn.execute(delete(keys).where(self._identity_where(keys, tenant, identity)))
            strong, weak = match_keys(versions)
            rows = [dict(tenant_id=tenant, source=identity[0], mbr_id=identity[1],
                         match_key=k, strong=s) for ks, s in ((strong, True), (weak, False))
                    for k in ks]
            if rows:
                conn.execute(insert(keys), rows)
        # If a changed key splits a cluster, the members left behind need a rebuild too.
        for golden_id in old_golden_ids:
            todo |= self._members_of(conn, tenant, golden_id)
        done = set()
        for identity in sorted(todo):
            if identity in done:
                continue
            cluster = self._cluster(conn, tenant, identity)
            done |= cluster
            sources = [source for source, _ in cluster]
            if len(set(sources)) < len(sources):
                # Two IDs from one source match the same person: do not guess.
                groups = [({member}, True) for member in sorted(cluster)]
            else:
                groups = [(cluster, False)]
            for group, ambiguous in groups:
                self._write_golden(conn, tenant, group, ambiguous)

    def _members_of(self, conn, tenant, golden_id):
        ident = db.identities
        return {(r.source, r.mbr_id) for r in conn.execute(
            select(ident.c.source, ident.c.mbr_id).where(
                ident.c.tenant_id == tenant, ident.c.golden_id == golden_id))}

    def _cluster(self, conn, tenant, start):
        keys = db.match_keys
        seen, frontier = {start}, [start]
        while frontier:
            current = frontier.pop()
            mine = select(keys.c.match_key).where(
                self._identity_where(keys, tenant, current), keys.c.strong.is_(True))
            for row in conn.execute(select(keys.c.source, keys.c.mbr_id).where(
                    keys.c.tenant_id == tenant, keys.c.match_key.in_(mine))):
                if (row.source, row.mbr_id) not in seen:
                    seen.add((row.source, row.mbr_id))
                    frontier.append((row.source, row.mbr_id))
        return seen

    def _write_golden(self, conn, tenant, group, ambiguous):
        ident, gold = db.identities, db.golden
        versions, claims = [], []
        for identity in sorted(group):
            versions += self._versions(conn, tenant, identity)
            claims += [json.loads(r.payload) for r in conn.execute(
                select(db.claims.c.payload).where(
                    self._identity_where(db.claims, tenant, identity)))]
        body = build_golden(versions, claims)
        if ambiguous:
            body["quality_flags"].append("ambiguous_match")
        # The smallest ID in the cluster, so the ID does not depend on arrival order.
        golden_id = min(self._opaque_id(tenant, *identity) for identity in group)
        for identity in group:
            where = self._identity_where(ident, tenant, identity)
            previous = conn.execute(select(ident.c.golden_id).where(where)).scalar_one()
            if previous != golden_id:
                conn.execute(update(ident).where(where).values(golden_id=golden_id))
                if not self._members_of(conn, tenant, previous):
                    removed = conn.execute(delete(gold).where(
                        gold.c.tenant_id == tenant, gold.c.golden_id == previous))
                    if removed.rowcount:
                        self._audit(conn, tenant, previous, "merged_away", [])
        where = and_(gold.c.tenant_id == tenant, gold.c.golden_id == golden_id)
        old = conn.execute(select(gold.c.body, gold.c.body_hash).where(where)).first()
        body_hash = digest(body)
        if old and old.body_hash == body_hash:
            return
        values = dict(
            name_norm=norm_name(body["last_name"], body["first_name"])[:200],
            care_manager=body["care_manager"] or "",
            gaps="|" + "|".join(body["open_gaps"]) + "|",
            gap_count=len(body["open_gaps"]),
            risk_score=body["risk_score"] or 0,
            last_contact_at=body["last_contact_at"] or "",
            next_appointment_at=body["next_appointment_at"] or "",
            contactable=body["contactable"], body_hash=body_hash,
            body=json.dumps(body, ensure_ascii=False))
        if old:
            before = json.loads(old.body)
            changed = [k for k in body if body[k] != before.get(k)]
            conn.execute(update(gold).where(where).values(**values))
            self._audit(conn, tenant, golden_id, "updated", changed)
        else:
            conn.execute(insert(gold).values(tenant_id=tenant, golden_id=golden_id, **values))
            self._audit(conn, tenant, golden_id, "created", [])

    def _audit(self, conn, tenant, golden_id, action, changed):
        conn.execute(insert(db.audit).values(
            tenant_id=tenant, golden_id=golden_id, action=action,
            at=self.clock().strftime(STAMP), changed_fields=json.dumps(sorted(changed))))

    # ---------- dead letters ----------
    def _dead_letter(self, conn, tenant, source, kind, raw, snapshot_date, reason):
        table = db.dead_letters
        key = digest([source, kind, snapshot_date, raw])
        where = and_(table.c.tenant_id == tenant, table.c.id == key)
        if conn.execute(select(table.c.id).where(where)).first() is None:
            conn.execute(insert(table).values(
                tenant_id=tenant, id=key, source=source, kind=kind, reason=reason,
                snapshot_date=snapshot_date, attempts=1, resolved=False,
                payload=json.dumps(raw, ensure_ascii=False)))

    def dead_letters(self, tenant):
        table = db.dead_letters
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(
                select(table.c.id, table.c.source, table.c.kind, table.c.reason,
                       table.c.attempts).where(table.c.tenant_id == tenant,
                                               table.c.resolved.is_(False))
                .order_by(table.c.id).limit(500)).mappings()]

    def retry_dead_letters(self, tenant):
        """Re-run validation, e.g. after a parser fix is deployed."""
        table = db.dead_letters
        resolved = pending = 0
        with self._tenant_write(tenant) as conn:
            for row in conn.execute(select(table).where(
                    table.c.tenant_id == tenant, table.c.resolved.is_(False))).mappings().all():
                result = self._ingest(conn, tenant, row["source"], row["kind"],
                                      [json.loads(row["payload"])], row["snapshot_date"])
                ok = result["dead_lettered"] == 0
                resolved, pending = resolved + ok, pending + (not ok)
                conn.execute(update(table).where(
                    table.c.tenant_id == tenant, table.c.id == row["id"]).values(
                        attempts=row["attempts"] + 1, resolved=ok))
        return {"resolved": resolved, "still_failing": pending}

    # ---------- reads ----------
    @staticmethod
    def _view(golden_id, body):
        record = {"id": golden_id, **json.loads(body)}
        if not record["contactable"]:
            record["phone"] = None  # An agent cannot dial what it is never given.
        return record

    def get(self, tenant, any_id):
        """Look up by opaque ID. IDs merged into another record keep resolving."""
        ident, gold = db.identities, db.golden
        with self.engine.connect() as conn:
            row = conn.execute(select(gold.c.golden_id, gold.c.body).join(ident, and_(
                ident.c.tenant_id == gold.c.tenant_id,
                ident.c.golden_id == gold.c.golden_id)).where(
                    ident.c.tenant_id == tenant, ident.c.own_id == any_id)).first()
        return self._view(*row) if row else None

    def lookup(self, tenant, source, mbr_id):
        return self.get(tenant, self._opaque_id(tenant, source, mbr_id))

    def history(self, tenant, golden_id):
        table = db.audit
        with self.engine.connect() as conn:
            return [{"at": r.at, "action": r.action,
                     "changed_fields": json.loads(r.changed_fields)}
                    for r in conn.execute(select(table).where(
                        table.c.tenant_id == tenant, table.c.golden_id == golden_id)
                        .order_by(table.c.id))]

    def _page(self, where, order, limit, offset):
        gold = db.golden
        with self.engine.connect() as conn:
            total = conn.execute(select(func.count()).select_from(gold).where(where)).scalar_one()
            rows = conn.execute(select(gold.c.golden_id, gold.c.body).where(where)
                                .order_by(*order).limit(limit).offset(offset)).all()
        return {"total": total, "items": [self._view(*row) for row in rows]}

    def search(self, tenant, last_name=None, first_name=None, gap=None, care_manager=None,
               contactable=None, limit=50, offset=0):
        gold = db.golden
        where = [gold.c.tenant_id == tenant]
        if last_name:
            # norm_name keeps only a-z0-9, so it cannot contain LIKE wildcards.
            exact_last = norm_name(last_name)
            pattern = exact_last + norm_name(first_name) + "%"
            where.append(gold.c.name_norm.like(pattern))
        if gap:
            where.append(gold.c.gaps.contains(f"|{gap}|", autoescape=True))
        if care_manager:
            where.append(gold.c.care_manager == care_manager)
        if contactable is not None:
            where.append(gold.c.contactable.is_(contactable))
        return self._page(and_(*where), (gold.c.name_norm, gold.c.golden_id), limit, offset)

    def worklist(self, tenant, gap=None, limit=50, offset=0):
        """Contactable members with an open gap, most urgent first.

        Order: no appointment in the next 14 days, more open gaps, higher risk,
        longest since contact (never contacted first), then ID so ties are stable.
        """
        gold = db.golden
        now = self.clock()
        booked = and_(gold.c.next_appointment_at >= now.strftime(STAMP),
                      gold.c.next_appointment_at <= (now + APPOINTMENT_WINDOW).strftime(STAMP))
        where = [gold.c.tenant_id == tenant, gold.c.contactable.is_(True), gold.c.gap_count > 0]
        if gap:
            where.append(gold.c.gaps.contains(f"|{gap}|", autoescape=True))
        return self._page(and_(*where), (
            case((booked, 1), else_=0), gold.c.gap_count.desc(), gold.c.risk_score.desc(),
            gold.c.last_contact_at, gold.c.golden_id), limit, offset)

    def todays_calls(self, tenant, as_of=None, limit=20):
        """The members to call first, with gaps weighted up near measure-year end.

        Same exclusions as the worklist, and members with an appointment in the
        next 14 days still go last. Ties: risk, longest since contact, then ID.
        """
        gold = db.golden
        now = (datetime(as_of.year, as_of.month, as_of.day, tzinfo=timezone.utc)
               if as_of else self.clock())
        day = as_of or local_day(now)
        weight, days_left = self.weights.on(day)
        score = gold.c.risk_score + weight * gold.c.gap_count
        booked = and_(gold.c.next_appointment_at >= now.strftime(STAMP),
                      gold.c.next_appointment_at <= (now + APPOINTMENT_WINDOW).strftime(STAMP))
        with self.engine.connect() as conn:
            rows = conn.execute(
                select(gold.c.golden_id, gold.c.body, score.label("score"))
                .where(gold.c.tenant_id == tenant, gold.c.contactable.is_(True),
                       gold.c.gap_count > 0)
                .order_by(case((booked, 1), else_=0), score.desc(), gold.c.risk_score.desc(),
                          gold.c.last_contact_at, gold.c.golden_id).limit(limit)).all()
        return {"as_of": day.isoformat(), "days_to_measure_year_end": days_left,
                "gap_weight": weight,
                "items": [{"rank": n, "score": round(row.score, 2),
                           **self._view(row.golden_id, row.body)}
                          for n, row in enumerate(rows, 1)]}

    def review_queue(self, tenant):
        """Possible duplicates for a person to decide. Never merged automatically."""
        keys, ident = db.match_keys, db.identities
        groups = defaultdict(set)
        with self.engine.connect() as conn:
            shared = (select(keys.c.match_key).where(keys.c.tenant_id == tenant)
                      .group_by(keys.c.match_key).having(func.count() > 1))
            for row in conn.execute(select(keys.c.match_key, ident.c.golden_id).join(ident, and_(
                    ident.c.tenant_id == keys.c.tenant_id, ident.c.source == keys.c.source,
                    ident.c.mbr_id == keys.c.mbr_id)).where(
                        keys.c.tenant_id == tenant, keys.c.match_key.in_(shared))):
                groups[row.match_key].add(row.golden_id)
        return [list(g) for g in sorted({tuple(sorted(g)) for g in groups.values() if len(g) > 1})]

    def ready(self):
        with self.engine.connect() as conn:
            conn.execute(select(func.count()).select_from(db.golden))

    def stats(self, tenant):
        gold = db.golden

        def count(conn, table, *where):
            return conn.execute(select(func.count()).select_from(table).where(
                table.c.tenant_id == tenant, *where)).scalar_one()

        with self.engine.connect() as conn:
            result = {
                "source_record_versions": count(conn, db.source_records),
                "source_identities": count(conn, db.identities),
                "golden_records": count(conn, gold),
                "claims": count(conn, db.claims),
                "on_worklist": count(conn, gold, gold.c.contactable.is_(True),
                                     gold.c.gap_count > 0),
                "not_contactable": count(conn, gold, gold.c.contactable.is_(False)),
                "dead_letters_pending": count(conn, db.dead_letters,
                                              db.dead_letters.c.resolved.is_(False)),
            }
            result["last_change_at"] = conn.execute(select(func.max(db.audit.c.at)).where(
                db.audit.c.tenant_id == tenant)).scalar_one()
        result["possible_duplicates"] = len(self.review_queue(tenant))
        return result
