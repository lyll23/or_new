"""Exercise the real collector, package, and final workflow alert rule offline."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from or_pipeline.alert_policy import (KNOWN, EXPECTED_ERROR, finalize, verify_partial,
                                      verify_remote_publication)
from or_pipeline.collector import run_collection
from or_pipeline.http_capture import CaptureClient
from or_pipeline.package import build, sha256


class Response(io.BytesIO):
    def __init__(self, url, body, status=200, mime="application/json"):
        super().__init__(body)
        self.url, self.status = url, status
        self.headers = {"Content-Type": mime, "Content-Length": str(len(body))}

    def geturl(self):
        return self.url

    def getcode(self):
        return self.status


class AlertGateTests(unittest.TestCase):
    def capture(self, temp, errors, *, remove_model=None, change_slug=None):
        root = Path(temp)
        batch = root / "batch"
        models = [{"id": k, "canonical_slug": change_slug if k == remove_model and change_slug else v}
                  for k, v in {**KNOWN, "test/other": "test/other-1"}.items()]
        if remove_model and not change_slug:
            models = [m for m in models if m["id"] != remove_model]

        def transport(url, headers, timeout):
            path = urlsplit(url).path
            if path == "/api/v1/models":
                val = {"data": models, "total_count": len(models)}
            elif path in errors:
                status, val = errors[path]
                return Response(url, json.dumps(val).encode(), status)
            elif not path.startswith("/api/"):
                return Response(url, b"<!doctype html><html><body>Fixture</body></html>",
                                mime="text/html")
            else:
                val = {"data": []}
            return Response(url, json.dumps(val).encode())

        def factory(output, **options):
            options.update(min_interval=0, retries=0, transport=transport)
            return CaptureClient(output, **options)

        code = run_collection(batch, client_factory=factory)
        return batch, build(batch, root / "pkg"), code

    @staticmethod
    def errors(models=KNOWN):
        return {f"/api/v1/models/{m}/endpoints": (404, EXPECTED_ERROR) for m in models}

    def test_known_partial_publishes_warning_without_reclassifying_raw(self):
        with tempfile.TemporaryDirectory() as t:
            batch, manifest, code = self.capture(t, self.errors())
            self.assertEqual(code, 2)
            before = sha256(batch / "quality.json"), sha256(batch / "run.json")
            with patch("or_pipeline.alert_policy.verify_remote_publication") as remote:
                self.assertEqual(finalize("failure", "2", "success", "success", batch, manifest,
                                          "example/repo"), sorted(KNOWN))
                remote.assert_called_once()
            self.assertEqual(before, (sha256(batch / "quality.json"), sha256(batch / "run.json")))
            self.assertEqual(json.loads((batch / "quality.json").read_text())["status"], "partial")

    def test_one_known_failure_and_one_recovered(self):
        with tempfile.TemporaryDirectory() as t:
            model = next(iter(KNOWN))
            batch, manifest, code = self.capture(t, self.errors([model]))
            self.assertEqual(code, 2)
            self.assertEqual(verify_partial(batch, manifest)[1], [model])

    def test_normal_success_unchanged(self):
        self.assertEqual(finalize("success", "0", "success", "success", "", "", ""), [])

    def test_other_failures_do_not_pass(self):
        for other in (self.errors(["test/other"]),
                      {"/api/v1/providers": (404, EXPECTED_ERROR)},
                      {"/api/v1/models/openai/gpt-5.6-cyber/endpoints": (500, EXPECTED_ERROR)},
                      {"/api/v1/models/openai/gpt-5.6-cyber/endpoints": (404, {"error": "different"})},
                      {"/api/frontend/v1/stats/endpoint": (404, EXPECTED_ERROR)}):
            with self.subTest(extra=other), tempfile.TemporaryDirectory() as t:
                batch, manifest, code = self.capture(t, {**self.errors(), **other})
                self.assertEqual(code, 2)
                with self.assertRaises(ValueError):
                    verify_partial(batch, manifest)

    def test_canonical_slug_change_rejects_exception(self):
        with tempfile.TemporaryDirectory() as t:
            batch, manifest, code = self.capture(t, self.errors(),
                remove_model="openai/gpt-5.6-cyber", change_slug="openai/gpt-5.6-cyber-new")
            self.assertEqual(code, 2)
            with self.assertRaises(ValueError):
                verify_partial(batch, manifest)

    def test_missing_raw_rejects_exception(self):
        with tempfile.TemporaryDirectory() as t:
            batch, manifest, _ = self.capture(t, self.errors())
            raw = next((batch / "raw").glob("*.gz"))
            raw.unlink()
            with self.assertRaises(ValueError):
                verify_partial(batch, manifest)

    def test_unattempted_or_unverified_catalog_cannot_be_downgraded(self):
        for changes in ({"not_attempted_requests": 1}, {"catalog_verified": False},
                        {"model_plan_complete": False}, {"service_pause": {"status": 429}}):
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as t:
                batch, _, _ = self.capture(t, self.errors())
                q = batch / "quality.json"
                quality = json.loads(q.read_text())
                quality.update(changes)
                q.write_text(json.dumps(quality), encoding="utf-8")
                rebuilt = build(batch, Path(t) / "rebuilt")
                with self.assertRaises(ValueError):
                    verify_partial(batch, rebuilt)

    def test_packaging_publication_and_other_exit_codes_remain_failures(self):
        for outcomes in [("failure", "2", "failure", "skipped"), ("failure", "2", "success", "failure"),
                         ("failure", "1", "success", "success"), ("failure", "", "success", "success"),
                         ("cancelled", "2", "success", "success")]:
            with self.subTest(states=outcomes), self.assertRaises(ValueError):
                finalize(*outcomes, "", "", "example/repo")

    def test_remote_readback_required_and_wrong_digest_fails(self):
        with tempfile.TemporaryDirectory() as t:
            batch, manifest, _ = self.capture(t, self.errors())
            m, _ = verify_partial(batch, manifest)
            assets = [{"name": n, "size": p.stat().st_size, "digest": "sha256:" + sha256(p),
                       "state": "uploaded"} for n in [*(x["name"] for x in m["parts"]),
                                                        manifest.with_suffix(".sha256").name, manifest.name]
                      for p in [manifest.parent / n]]
            release = {"tag_name": m["release_tag"], "draft": False, "prerelease": False, "id": 42}
            with patch("or_pipeline.alert_policy.gh", side_effect=[json.dumps(release), json.dumps([assets])]):
                verify_remote_publication(manifest, m, "example/repo")
            assets[0]["digest"] = "sha256:" + "0" * 64
            with patch("or_pipeline.alert_policy.gh", side_effect=[json.dumps(release), json.dumps([assets])]):
                with self.assertRaises(ValueError):
                    verify_remote_publication(manifest, m, "example/repo")
            with patch("or_pipeline.alert_policy.verify_remote_publication", side_effect=ValueError("missing")):
                with self.assertRaises(ValueError):
                    finalize("failure", "2", "success", "success", batch, manifest, "example/repo")


if __name__ == "__main__":
    unittest.main()
