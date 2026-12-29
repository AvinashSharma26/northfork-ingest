"""python -m app.cli load DIR   |   python -m app.cli pull BASE_URL"""
import argparse
import json
import os
from pathlib import Path

from .client import SourceClient
from .main import store_from_env


def load_dir(store, folder, tenant, source):
    folder = Path(folder)
    results = []
    for path in sorted(folder.glob("members_page_*.json")):
        body = json.loads(path.read_text())
        results.append(store.ingest(tenant, source, "member", body["data"], body["snapshot_date"]))
    claims = folder / "recent_claims.json"
    if claims.exists():
        results.append(store.ingest(tenant, source, "claim",
                                    json.loads(claims.read_text())["data"]))
    return results


def pull(store, client, tenant, source):
    # Each page commits on its own, and replays are no-ops, so after a crash
    # simply run it again from page 1.
    results = [store.ingest(tenant, source, "member", b["data"], b["snapshot_date"])
               for b in client.member_pages()]
    results.append(store.ingest(tenant, source, "claim", client.claims()["data"]))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["load", "pull"])
    parser.add_argument("target")
    parser.add_argument("--tenant", default="northfork")
    parser.add_argument("--source", default="veridian")
    args = parser.parse_args()
    if args.command == "load":
        output = load_dir(store_from_env(), args.target, args.tenant, args.source)
    else:
        source_client = SourceClient(args.target, os.environ["SOURCE_TOKEN"])
        output = pull(store_from_env(), source_client, args.tenant, args.source)
    print(json.dumps(output, indent=2))
