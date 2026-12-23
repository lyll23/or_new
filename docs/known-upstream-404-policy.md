# Known upstream endpoint-list 404 warning policy

2026-12-23: original archives from December 22 (run 51017425350) and
December 23 (run 51291069947) and direct public API checks showed identical
Not Found responses for these exact catalog identities:

- `openai/gpt-5.6-cyber` (`openai/gpt-5.6-cyber-20260807`)
- `google/gemini-2.5-pro-preview` (`google/gemini-2.5-pro-preview-06-05`)

Only `GET /api/v1/models/{id}/endpoints` is in scope. The public catalog
still listed both, so this is not a confirmed permanent model removal.

The collector continues to attempt every request, retains the HTTP response
and raw hash, records the row as failed, sets `quality.json` and `run.json`
to `partial`, and exits 2. No series is filled with zeros. The workflow's
final alert step may convert that particular exit to a GitHub warning only
if the actual final failed requests match this list and canonical identity,
all other planned requests passed, the full catalog and plan are verified,
and the immutable package and publication are verified. The full local
inventory, manifest sidecar and part hashes and the remote published asset
names, sizes and digests are checked. A new failure, changed identity or
response, incomplete plan, package or publication failure remains red.

When an endpoint recovers, it is counted as an ordinary success. If removed
from the catalog, it is no longer in the current plan; old originals remain.
Do not extend the list to generic 404s or other endpoints. To retire this
policy, remove the verified identity from the allowlist; don't delete data.
