"""The merge rule, as a pure function of a SET of records.

Because the result depends only on what has been received, never on the order it
arrived in, replays and late files cannot change a golden record incorrectly.
"""
from dataclasses import dataclass

from .normalize import norm_name, norm_phone, digest, parse_opt_out, to_utc

VOID_STATUSES = {"denied", "reversed", "rejected", "void", "voided"}
ATTRIBUTES = ("first_name", "last_name", "sex", "birth_year", "preferred_language",
              "phone", "care_manager", "risk_score", "open_gaps", "next_appointment_at")


@dataclass(frozen=True)
class Version:
    source: str
    mbr_id: str
    event_time: str | None
    content_hash: str
    payload: dict

    @property
    def order(self):
        # Newest event time wins; missing times lose; ties: source, then hash.
        return (self.event_time or "", self.source, self.content_hash)


def newest_first(versions):
    return sorted(versions, key=lambda v: v.order, reverse=True)


def first_value(ordered, field):
    """Newest non-blank value, so a sparse feed cannot erase a known value."""
    for version in ordered:
        value = version.payload.get(field)
        if value is not None and value != "":
            return value
    return None


def closing_codes(claims, measure_year):
    """Codes closed by a valid claim. The latest claim per service decides."""
    latest = {}
    for claim in claims:
        key = (claim["code"], claim["service_date"])
        # On the same received date a void beats a paid claim, so the gap stays open.
        void = (claim.get("status") or "").lower() in VOID_STATUSES
        rank = (claim["received_date"], void, digest(claim))
        if key not in latest or rank > latest[key][0]:
            latest[key] = (rank, void, claim)
    return {
        claim["code"]
        for _, void, claim in latest.values()
        if claim.get("note") == "closes_gap"
        and not void
        and claim["service_date"][:4] == measure_year
    }


def build_golden(versions, claims):
    ordered = newest_first(versions)
    record = {field: first_value(ordered, field) for field in ATTRIBUTES}
    record["next_appointment_at"] = to_utc(record["next_appointment_at"])

    # The contact time and outcome describe one event, so they move together.
    contacts = [v for v in ordered if v.payload.get("last_contact_at")]
    contact = max(contacts, default=None,
                  key=lambda v: (to_utc(v.payload["last_contact_at"]), v.order))
    record["last_contact_at"] = to_utc(contact.payload["last_contact_at"]) if contact else None
    record["last_contact_outcome"] = (
        contact.payload.get("last_contact_outcome") if contact else None)

    # Opt-out and death are sticky: any source, any version.
    opt_outs = [parse_opt_out(v.payload.get("outreach_opt_out")) for v in ordered]
    record["opted_out"] = True in opt_outs
    record["deceased_date"] = first_value(ordered, "deceased_date")

    reported = sorted(set(record["open_gaps"] or []))
    measure_year = (ordered[0].event_time or "")[:4]
    closed = closing_codes(claims, measure_year)
    record["gaps_closed_by_claim"] = [g for g in reported if g in closed]
    record["open_gaps"] = (
        [] if record["deceased_date"] else [g for g in reported if g not in closed])
    record["contactable"] = not record["opted_out"] and not record["deceased_date"]

    flags = []
    if all(value is None for value in opt_outs):
        flags.append("opt_out_unknown")
    if "BCS-E" in reported and record["sex"] == "M":
        flags.append("bcs_sex_review")
    if record["last_contact_outcome"] == "wrong_number":
        flags.append("phone_suspect")
    record["quality_flags"] = flags
    record["as_of"] = ordered[0].event_time
    record["sources"] = sorted(
        {(v.source, v.mbr_id) for v in versions})
    record["sources"] = [{"source": s, "mbr_id": m} for s, m in record["sources"]]
    return record


def match_keys(versions):
    """(strong, weak) match keys for one source identity.

    Strong = full DOB + name + (phone or address): safe to link across sources.
    Weak = name + birth year: only ever a suggestion for a person to review.
    """
    ordered = newest_first(versions)
    name = norm_name(first_value(ordered, "first_name"), first_value(ordered, "last_name"))
    dob = first_value(ordered, "dob")
    year = first_value(ordered, "birth_year") or (dob[:4] if dob else None)
    phone = norm_phone(first_value(ordered, "phone"))
    address = norm_name(first_value(ordered, "address"))
    strong = []
    if name and dob:
        if phone:
            strong.append(digest([to_utc(dob), name, "phone", phone]))
        if address:
            strong.append(digest([to_utc(dob), name, "address", address]))
    weak = [digest([str(year), name])] if name and year else []
    return strong, weak
