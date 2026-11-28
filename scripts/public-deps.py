#!/usr/bin/env python3
"""No type from a 0.x dependency in the public API: its next minor would be a break of ours.

Reads the rustdoc JSON of each crate named (target/public-deps/doc/<crate>.json, which
scripts/check.sh writes) and walks every public item: signatures, fields, variants, bounds and
trait impls, though not blanket or auto-trait impls. A type from a crate that `cargo metadata`
resolves to a 0.x version, other than the workspace's own, fails it.
"""
import json
import subprocess
import sys

meta = json.loads(subprocess.run(
    ["cargo", "metadata", "--format-version", "1", "--all-features"],
    check=True, capture_output=True, text=True).stdout)
members = set(meta["workspace_members"])
unstable = {
    t["name"].replace("-", "_")
    for p in meta["packages"] if p["id"] not in members and p["version"].startswith("0.")
    for t in p["targets"] if "lib" in t["kind"] or "proc-macro" in t["kind"]
}

failed = False
for krate in sys.argv[1:]:
    doc = json.load(open(f"target/public-deps/doc/{krate}.json"))
    crates, paths = doc["external_crates"], doc["paths"]
    found = set()

    def walk(x, where):
        if isinstance(x, dict):
            rp = x.get("resolved_path")
            p = paths.get(str(rp["id"])) if isinstance(rp, dict) else None
            if p and p["crate_id"] != 0 and crates[str(p["crate_id"])]["name"] in unstable:
                found.add(("::".join(p["path"]), where))
            for k, v in x.items():
                if k not in ("docs", "links", "attrs", "span"):
                    walk(v, where)
        elif isinstance(x, list):
            for v in x:
                walk(v, where)

    for item in doc["index"].values():
        if item["crate_id"] != 0:
            continue
        impl = item["inner"].get("impl")
        if impl and (impl.get("blanket_impl") or impl.get("is_synthetic")):
            continue
        span = item.get("span")
        walk(item["inner"], f'{span["filename"]}:{span["begin"][0]}' if span else item.get("name"))

    for ty, where in sorted(found):
        print(f"{krate}: {ty} in the public API, at {where}")
        failed = True

sys.exit(1 if failed else 0)
