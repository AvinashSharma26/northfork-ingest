"""Schema. Every table is keyed by tenant_id first."""
from sqlalchemy import (Boolean, Column, Float, Index, Integer, MetaData, String, Table, Text,
                        create_engine)
from sqlalchemy.pool import StaticPool

metadata = MetaData()


def tenant():
    return Column("tenant_id", String(64), primary_key=True)


source_records = Table(
    "source_records", metadata, tenant(),
    Column("source", String(64), primary_key=True),
    Column("mbr_id", String(128), primary_key=True),
    Column("content_hash", String(64), primary_key=True),
    Column("event_time", String(20)),
    Column("payload", Text, nullable=False))

claims = Table(
    "claims", metadata, tenant(),
    Column("source", String(64), primary_key=True),
    Column("mbr_id", String(128), primary_key=True),
    Column("content_hash", String(64), primary_key=True),
    Column("payload", Text, nullable=False))

identities = Table(
    "identities", metadata, tenant(),
    Column("source", String(64), primary_key=True),
    Column("mbr_id", String(128), primary_key=True),
    Column("own_id", String(40), nullable=False),
    Column("golden_id", String(40), nullable=False),
    Index("ix_identity_own", "tenant_id", "own_id"),
    Index("ix_identity_golden", "tenant_id", "golden_id"))

match_keys = Table(
    "match_keys", metadata, tenant(),
    Column("source", String(64), primary_key=True),
    Column("mbr_id", String(128), primary_key=True),
    Column("match_key", String(64), primary_key=True),
    Column("strong", Boolean, nullable=False),
    Index("ix_match_key", "tenant_id", "match_key"))

golden = Table(
    "golden_records", metadata, tenant(),
    Column("golden_id", String(40), primary_key=True),
    Column("name_norm", String(200), nullable=False),
    Column("care_manager", String(100), nullable=False),
    Column("gaps", String(200), nullable=False),
    Column("gap_count", Integer, nullable=False),
    Column("risk_score", Float, nullable=False),
    Column("last_contact_at", String(20), nullable=False),
    Column("next_appointment_at", String(20), nullable=False),
    Column("contactable", Boolean, nullable=False),
    Column("body_hash", String(64), nullable=False),
    Column("body", Text, nullable=False),
    Index("ix_golden_rank", "tenant_id", "contactable", "gap_count", "risk_score"),
    Index("ix_golden_name", "tenant_id", "name_norm"))

# Field NAMES only, never values: an audit trail should not be a second PHI store.
audit = Table(
    "merge_audit", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("tenant_id", String(64), nullable=False),
    Column("golden_id", String(40), nullable=False),
    Column("at", String(20), nullable=False),
    Column("action", String(20), nullable=False),
    Column("changed_fields", Text, nullable=False),
    Index("ix_audit", "tenant_id", "golden_id"))

dead_letters = Table(
    "dead_letters", metadata, tenant(),
    Column("id", String(64), primary_key=True),
    Column("source", String(64), nullable=False),
    Column("kind", String(10), nullable=False),
    Column("snapshot_date", String(40)),
    Column("reason", String(200), nullable=False),
    Column("attempts", Integer, nullable=False),
    Column("resolved", Boolean, nullable=False),
    Column("payload", Text, nullable=False))


def make_engine(url):
    # hide_parameters: a database error must not print member data into the logs.
    if url.startswith("sqlite"):
        options = {"connect_args": {"check_same_thread": False}}
        if ":memory:" in url or url == "sqlite://":
            options["poolclass"] = StaticPool
        engine = create_engine(url, hide_parameters=True, **options)
    else:
        for prefix in ("postgres://", "postgresql://"):
            if url.startswith(prefix):
                url = "postgresql+psycopg://" + url[len(prefix):]
        engine = create_engine(url, hide_parameters=True, pool_pre_ping=True,
                               # Transaction poolers (Neon, PgBouncer) can break prepared statements.
                               connect_args={"prepare_threshold": None})
    metadata.create_all(engine)
    return engine
