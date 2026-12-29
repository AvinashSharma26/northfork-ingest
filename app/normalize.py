"""Pure parsing and validation. Nothing here touches the database."""
import hashlib
import json
import re
import unicodedata
from datetime import date, datetime, timezone

OPT_OUT_TRUE = {"y", "yes", "true", "t", "1"}
OPT_OUT_FALSE = {"n", "no", "false", "f", "0"}


def to_utc(value):
    """Return a fixed-width UTC string (sorts chronologically), or None if blank.

    Dates become midnight UTC. Timestamps without an offset are read as UTC.
    Raises ValueError on anything unparseable, so the record is dead-lettered.
    """
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("timestamp must be a string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_opt_out(value):
    """True, False, or None when the source left it blank.

    An unrecognised non-blank code counts as opted out: wrongly contacting
    someone is worse than wrongly skipping them.
    """
    text = "" if value is None else str(value).strip().lower()
    if text == "":
        return None
    return text not in OPT_OUT_FALSE


def norm_name(*parts):
    text = unicodedata.normalize("NFKD", " ".join(p or "" for p in parts))
    return re.sub(r"[^a-z0-9]", "", text.casefold())


def norm_phone(value):
    return re.sub(r"\D", "", value or "")[-10:]


def digest(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


def validate_member(raw, snapshot_date=None):
    """Return the record's event time in UTC, or raise ValueError(reason).

    Reasons never contain field values, because they are logged and displayed.
    """
    if not isinstance(raw, dict):
        raise ValueError("record is not an object")
    if not isinstance(raw.get("mbr_id"), str) or not raw["mbr_id"].strip():
        raise ValueError("mbr_id missing")
    gaps = raw.get("open_gaps")
    if gaps is not None and not (
        isinstance(gaps, list) and all(isinstance(g, str) for g in gaps)
    ):
        raise ValueError("open_gaps must be a list of codes")
    risk = raw.get("risk_score")
    if risk is not None and (isinstance(risk, bool) or not isinstance(risk, (int, float))):
        raise ValueError("risk_score must be a number")
    for field in ("first_name", "last_name", "phone", "address", "care_manager", "sex",
                  "preferred_language", "last_contact_outcome"):
        if raw.get(field) is not None and not isinstance(raw[field], str):
            raise ValueError(f"{field} must be text")
    birth_year = raw.get("birth_year")
    if birth_year is not None and (isinstance(birth_year, bool) or not isinstance(birth_year, int)):
        raise ValueError("birth_year must be a whole number")
    for field in ("last_contact_at", "deceased_date", "next_appointment_at", "dob"):
        try:
            to_utc(raw.get(field))
        except ValueError:
            raise ValueError(f"{field} is not a valid date/time") from None
    try:
        return to_utc(raw.get("updated_at") or snapshot_date)
    except ValueError:
        raise ValueError("event time is not a valid date/time") from None


def validate_claim(raw):
    if not isinstance(raw, dict):
        raise ValueError("claim is not an object")
    for field in ("mbr_id", "code", "service_date", "received_date"):
        if not isinstance(raw.get(field), str) or not raw[field].strip():
            raise ValueError(f"{field} missing")
    for field in ("note", "status"):
        if raw.get(field) is not None and not isinstance(raw[field], str):
            raise ValueError(f"{field} must be text")
    try:
        service = date.fromisoformat(raw["service_date"])
        received = date.fromisoformat(raw["received_date"])
    except ValueError:
        raise ValueError("claim date is not a valid date") from None
    if service > received:
        raise ValueError("service_date is after received_date")
