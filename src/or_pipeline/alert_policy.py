"""Strict workflow-only exception for two independently verified upstream 404s.

The collector still exits 2; archived run/quality remain partial. No request,
raw file, statistical row or historical release is rewritten by this policy.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import re

from .collector import DEFAULT_CONFIG, build_non_catalog_plan
from .http_capture import read_captured_body
from .package import gh, remote_digest, sha256, validate_manifest, safe_relative
from .sync import verify_existing

# Verified against original captures on 2026-12-22/23 and direct official API
# retests on 2026-12-23. Exact catalog identity AND endpoint, not a wildcard.
KNOWN = {
    "openai/gpt-5.6-cyber": "openai/gpt-5.6-cyber-20260807",
    "google/gemini-2.5-pro-preview": "google/gemini-2.5-pro-preview-06-05",
}
EXPECTED_ERROR = {"error": {"message": "Not Found", "code": 404}}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def verify_partial(batch: Path, manifest_path: Path):
    """Return the exact missing model IDs or fail closed."""
    batch, manifest_path = Path(batch), Path(manifest_path)
    run, quality, catalog, plan = [read_json(batch / name) for name in
                                  ("run.json", "quality.json", "catalog.json", "plan.json")]
    m = read_json(manifest_path)
    validate_manifest(m)
    require(m["collector_status"] == run["status"] == quality["status"] == "partial"
            and run["exit_code"] == 2 and run["finished_at_utc"], "Not a completed partial capture")
    require(not m["missing_required_files"] and plan["run_id"] == catalog["run_id"] == run["run_id"],
            "Required files or run identity mismatch")
    require(quality["catalog_verified"] is True and catalog["verified"] is True
            and plan["catalog_verified"] is True and not catalog["catalog_errors"]
            and not quality["catalog_errors"] and catalog["pagination_terminal_reached"] is True,
            "Catalog incomplete")
    require(quality["all_catalog_models_planned"] is True and quality["model_plan_complete"] is True
            and plan["model_plan_complete"] is True and plan["no_model_sampling"] is True
            and quality["no_model_sampling"] is True and quality["service_pause"] is None
            and quality["not_attempted_requests"] == 0, "Incomplete plan or service pause")
    models = {x["id"]: x for x in catalog["models"]}
    n = len(models)
    require(n > 0 and n == len(catalog["models"]) == catalog["model_count"] == quality["model_count"]
            == quality["catalog_model_count"] == quality["models_with_all_requests_attempted"]
            == quality["models_with_any_attempt"]
            and set(plan["catalog_model_ids"]) == set(models)
            and len(plan["catalog_model_ids"]) == n, "Catalog identities/counts disagree")

    config = read_json(DEFAULT_CONFIG)
    require(run["config_sha256"] == sha256(DEFAULT_CONFIG), "Unexpected collector config")
    planned = {x["request_id"]: x for x in plan["requests"]}
    current = build_non_catalog_plan(config, catalog["models"], True)
    current_by_id = {x["request_id"]: x for x in current}
    require({k: v for k, v in planned.items() if v["endpoint"] != "catalog"} == current_by_id,
            "Actual plan differs from configured full plan")
    catalog_ids = {p["request_id"] for p in catalog["pages"] if p["ok"] is True}
    require(catalog_ids and catalog_ids == {k for k, v in planned.items() if v["endpoint"] == "catalog"}
            and len(catalog_ids) == len(catalog["pages"]), "Catalog page plan mismatch")
    total = len(planned)
    require(total == len(plan["requests"]) == run["planned_requests"] == quality["planned_requests"]
            == quality["attempted_requests"], "Planned/attempted request count mismatch")

    # Verify the packaged original files, immutable run and sidecar before
    # considering the alert exception. The publisher has already verified parts.
    require(manifest_path.with_suffix(".sha256").read_text(encoding="ascii").strip()
            == sha256(manifest_path) + "  " + manifest_path.name, "Package sidecar mismatch")
    verify_existing(batch, m)
    for part in m["parts"]:
        p = manifest_path.parent / part["name"]
        require(p.stat().st_size == part["bytes"] and sha256(p) == part["sha256"],
                "Package part mismatch")

    groups = defaultdict(list)
    raw_paths = set()
    for line in (batch / "manifest.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        spec = planned[row["request_id"]]
        require(row["endpoint"] == spec["endpoint"] and row["model_id"] == spec["model_id"]
                and row["plan_url"] == spec["url"] and row["plan_params"] == spec["params"],
                "Attempt does not match plan")
        if row.get("path"):
            path = safe_relative(row["path"]).as_posix()
            require(path.startswith("raw/") and path not in raw_paths, "Invalid raw evidence path")
            raw_paths.add(path)
        groups[row["request_id"]].append(row)
    require(set(groups) == set(planned) and raw_paths == {x["path"] for x in m["files"]
            if x["path"].startswith("raw/")}, "Missing request or raw file")
    require(sum(map(len, groups.values())) == quality["HTTP_attempt_records"], "Attempt count mismatch")
    finals = []
    for attempts in groups.values():
        attempts.sort(key=lambda row: row["attempt"])
        require([row["attempt"] for row in attempts] == list(range(1, len(attempts) + 1)),
                "Attempt sequence mismatch")
        finals.append(attempts[-1])
    failures = [row for row in finals if row["ok"] is not True]
    require(0 < len(failures) <= len(KNOWN) and len(failures) == quality["failed_requests"]
            == len(quality["errors"]) and len(finals) - len(failures) == quality["successful_requests"],
            "Quality errors do not match terminal attempts")
    require(all(r["ok"] is True and r["status"] == 200 and r["http_status"] == 200
                and r["body_complete"] is True and r["response_validation"]["valid"] is True
                and r.get("path") for r in finals if r["ok"] is True), "Invalid successful response")
    errors = {e["request_id"]: e for e in quality["errors"]}
    missing = []
    for row in failures:
        model = row["model_id"]
        url = f"https://openrouter.ai/api/v1/models/{model}/endpoints"
        err = errors[row["request_id"]]
        require(model in KNOWN and models[model]["canonical_slug"] == KNOWN[model]
                and model not in missing and row["endpoint"] == "model_endpoints"
                and row["status"] == row["http_status"] == 404
                and row["error"] == "HTTP_404" and row["body_complete"] is True
                and row["plan_url"] == row["url"] == row["final_url"] == url
                and row["plan_params"] == {} and not row["retry_planned"]
                and err["attempted"] is True and err["model_id"] == model
                and err["endpoint"] == row["endpoint"] and err["url"] == url
                and err["status"] == 404 and err["error"] == "HTTP_404"
                and err["raw_path"] == row["path"], "New, changed, or unverified failure")
        require(json.loads(read_captured_body(batch, row)) == EXPECTED_ERROR,
                "Unexpected upstream response body")
        missing.append(model)
    return m, sorted(missing)


def verify_remote_publication(manifest_path: Path, m, repository):
    """Read-only confirmation of every published asset, including manifest last."""
    require(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository), "Invalid repository")
    release = json.loads(gh(["api", f"repos/{repository}/releases/tags/{m['release_tag']}"]))
    require(release["tag_name"] == m["release_tag"] and not release["draft"]
            and not release["prerelease"], "Release is not public")
    pages = json.loads(gh(["api", f"repos/{repository}/releases/{release['id']}/assets?per_page=100",
                           "--paginate", "--slurp"]))
    assets = [a for page in pages for a in page]
    expected = [(p["name"], p["bytes"], p["sha256"]) for p in m["parts"]]
    for p in (manifest_path.with_suffix(".sha256"), manifest_path):
        expected.append((p.name, p.stat().st_size, sha256(p)))
    for name, size, digest in expected:
        matches = [a for a in assets if a["name"] == name]
        require(len(matches) == 1, "Published asset missing or ambiguous: " + name)
        a = matches[0]
        require(a["state"] == "uploaded" and a["size"] == size, "Published asset size/state mismatch")
        # GitHub supplies a digest for current assets; older entries can be read back.
        actual = a.get("digest")
        require((actual == "sha256:" + digest) if actual else
                (remote_digest(a["browser_download_url"]) == digest), "Published asset digest mismatch")


def finalize(capture, capture_exit, package, publish, batch, manifest, repository):
    require(package == publish == "success", "Package or publication failed; inspect retained originals")
    if capture == "success" and capture_exit == "0":
        return []
    require(capture == "failure" and capture_exit == "2", "Unexpected capture failure/exit")
    m, missing = verify_partial(Path(batch), Path(manifest))
    verify_remote_publication(Path(manifest), m, repository)
    return missing


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("capture", "capture-exit", "package", "publish", "batch", "manifest", "repository"):
        p.add_argument("--" + arg, required=True)
    a = p.parse_args()
    try:
        missing = finalize(a.capture, a.capture_exit, a.package, a.publish, a.batch, a.manifest, a.repository)
    except Exception as exc:
        print(f"::error::Capture/archival alert gate failed: {exc}")
        return 1
    if missing:
        print("::warning::Verified known upstream HTTP 404: " + ", ".join(missing)
              + ". Archive published and verified; collector quality is PARTIAL, not complete. Missing is not zero.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
