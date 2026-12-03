# bridex-plugin-runners-gate

The gate between Bridex agents and heavy compute: an agent submits ONE
operation, a **Cloud Run Job** executes it against a shared GCS bucket, and
the agent is woken **in its original session** with the result. HMAC-signed
callback for speed, execution polling for truth — a worker that dies without
calling back still resolves (failure wakeup on execution state or deadline).

The gate is deliberately dumb: it does not know what any operation means.
Worker images own the semantics; the gate owns submission, routing,
callbacks, the watchdog and the durable job ledger (survives restarts).

## Install

From the Bridex plugin catalog (Settings → Plugins), or copy this directory
to `$BRIDEX_HOME/plugins/runners-gate/` and restart.

`kind: integration` is load-bearing: the gate needs HTTP routes and agent
wakeups, which only in-process plugins have. Do not change it to `tool`.

## Configure

```yaml
plugins:
  runners-gate:
    config:
      callback_base: https://your-instance.example.com   # public URL of this instance
      bucket: your-shared-bucket                          # GCS, same region as the jobs
      runners:
        montage:
          job: projects/<project>/locations/<region>/jobs/render-worker
          ops: [video_compose, video_stitch, subtitle_gen]
        convert:
          job: projects/<project>/locations/<region>/jobs/convert-worker
          ops: [pdf_to_png]
          bucket: optional-per-runner-override
```

Plus one env var (Settings → the plugin card shows `needs env` until set):

- `RUNNERS_GATE_CALLBACK_SECRET` — shared HMAC secret; set the same value as
  `RUNNER_CALLBACK_SECRET` on every worker job template.

Op names must be unique across runners — submissions route by op, agents
never need to know runners exist. `probe` (every worker's built-in
self-test) is the one op that takes an explicit `runner` argument.

## Dashboard tile

On hosts that support `ctx.registerStat` (bridex ≥ the 2026-09 image) the gate
contributes a "Runners" tile to the dashboard home: currently running jobs
and the shared bucket's used space (GCS listing, cached 5 min; buckets over
50k objects report a lower bound).

## The last mile (both directions)

The instance does NOT mount the bucket — the gate walks the last mile itself:
inputs listed as `artifacts/...` are uploaded to `inbox/<job>/` before launch
(args referencing the same paths are rewritten in lockstep), and finished
outputs are downloaded into the workspace at `artifacts/renders/<job>/` before
the agent wakes — the wakeup lists paths the agent can actually touch. If a
download fails, the wakeup falls back to bucket-relative paths with the error.

## Worker contract

Per execution the job receives env `RUNNER_JOB_SPEC` (JSON):

```json
{ "job_id": "rj-…", "op": "video_stitch", "args": {…}, "inputs": ["path", …],
  "bucket": "…", "callback_url": "https://…/api/v1/x/runners-gate/callback" }
```

The worker reads inputs from the bucket (mounted at `/data` on Cloud Run),
works in local tmp, copies whole files back, then POSTs to `callback_url`:

```json
{ "job_id": "rj-…", "ok": true, "outputs": ["renders/rj-…/out.mp4"] }
{ "job_id": "rj-…", "ok": false, "error": "…" }
```

signed with header `x-runner-signature: hex(hmac_sha256(secret, raw_body))`.
See `bridex-runner-base` for a ready-made worker harness implementing this
contract.

## GCP-resident by design

Auth to Cloud Run rides the instance VM's metadata server — instance and
jobs live in one GCP project, no key files anywhere. The instance VM's
service account needs `run.jobs.run` + `run.executions.get` on the jobs.

## skill_script (0.4.0)

`op: "skill_script"` runs a skill's own builder script on the worker instead of
the instance — assemblers and caption burners keep their recipes and gates,
only the place they run moves. Args:

```json
{"script": "creative-projects/scripts/cartoon_assemble.py",
 "argv": ["artifacts/t-123/_work/scene_manifest.json"],
 "cwd": "artifacts/t-123/_work",
 "outputs": ["final.mp4"],
 "timeout_min": 25}
```

`script` is a path in the skill library or an `artifacts/...` script the agent keeps in its workspace; `outputs` may be empty for a check that only prints (the log comes back either way).

The gate bundles the script's skill folder, the work folder and every
`/data/...` file or folder named in argv or in the text files there (two
passes), uploads one `bundle.tgz`, and when the job lands puts each output back
at its original path and hands the agent the full `run.log`. Requires the
instance home at `/data`; the worker image must serve `skill_script`
(bridex-runner-montage ≥ 0.5).

A named folder that holds a whole artifacts folder, workspace, `/data/home`,
`/data/tools` or `/data/skills` is not shipped — a skill's note about where
results go is not an input — and the agent is told which ones were left out.
The walk is asynchronous and stops at 20 000 files or 3 GB (0.6.3).

**Media cache (0.7, `bundle_cache: true`).** A work folder holds every earlier
version of an order: one master in five folders of the same bundle, a step
shipping 1–2 GB to use 50–300 MB, 118 GB uploaded by one team in eleven hours
(2026-12-02). With the cache on, each media file of 128 KB or more is hashed
(`sha256sum`, off the server's thread, remembered by size and mtime) and kept
once in the bucket under `cache/<sha256>`; the bundle carries the small files,
and `inbox/<job>/cache.json` lists path → hash for the worker to copy back
before the run. A finished job's outputs are copied into the cache inside the
bucket, so the next step does not send them up again. Turn it on only with a
worker that reads `cache_manifest` (cloud-runner-montage ≥ 0.6.14) and a
lifecycle rule deleting `cache/` after 7 days; an object older than 5 days is
written again before a job leans on it.
