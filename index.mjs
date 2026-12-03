import crypto from "node:crypto";
import fs from "node:fs";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const run = promisify(execFile);

/**
 * runners-gate: agents submit heavy operations; Cloud Run Jobs execute them
 * against a shared GCS bucket; the worker calls back with an HMAC-signed
 * result and the requesting agent is woken IN ITS ORIGINAL SESSION. A
 * watchdog polls Cloud Run for jobs that died without calling back — hook
 * for speed, polling for truth.
 *
 * Several runners (different worker images) hang off one gate; submissions
 * route by operation name, which must be unique across runners:
 *
 *   plugins:
 *     runners-gate:
 *       config:
 *         callback_base: https://bridex.example.com
 *         bucket: my-shared-bucket
 *         runners:
 *           montage:
 *             job: projects/<p>/locations/<l>/jobs/render-worker
 *             ops: [video_compose, video_stitch, subtitle_gen]
 *           convert:
 *             job: projects/<p>/locations/<l>/jobs/convert-worker
 *             ops: [pdf_to_png]
 *             bucket: optional-override
 *
 * GCP-resident by design: auth rides the VM metadata server — the instance
 * and the jobs live in one project, no key files anywhere. The only secret
 * is RUNNERS_GATE_CALLBACK_SECRET, shared with the worker images.
 */

const DEFAULT_DEADLINE_MIN = 30;
const WATCH_INTERVAL_MS = 90_000;
/** How long a succeeded execution may stay without its callback before the gate fetches the outputs itself. */
const CALLBACK_GRACE_MS = 3 * 60_000;
/** A pending job this long past its deadline is closed without waking anyone. */
const STALE_AFTER_MS = 2 * 3_600_000;
// finished jobs are kept this long for runner_status — the agent got its
// result when it was woken; a busy team ran 1 500 jobs a day, and a week of
// them was a 10 MB ledger rewritten on every launch and callback (2026-11-24)
const LEDGER_TTL_DAYS = 2;

export default async function activate(ctx) {
  const { z, log } = ctx;
  const secret = process.env.RUNNERS_GATE_CALLBACK_SECRET ?? "";

  // -- config: the runner map ----------------------------------------------

  const cfg = ctx.config ?? {};
  const callbackBase = String(cfg.callback_base ?? "").replace(/\/+$/, "");
  const defaultBucket = String(cfg.bucket ?? "");
  /** @type {Record<string, {job: string, ops: string[], bucket?: string, op_args?: Record<string, {required?: string[], optional?: string[], paths?: string[]}>}>} */
  const runners = typeof cfg.runners === "object" && cfg.runners ? cfg.runners : {};

  const opToRunner = new Map();
  for (const [name, r] of Object.entries(runners)) {
    for (const op of r.ops ?? []) {
      if (opToRunner.has(op))
        throw new Error(
          `op "${op}" is declared by both "${opToRunner.get(op)}" and "${name}" — op names must be unique across runners (route by op is the whole point)`,
        );
      opToRunner.set(op, name);
    }
  }
  // probe is every worker image's built-in self-test; it routes via `runner`
  const allOps = [...opToRunner.keys()];

  // Per-op argument contracts (runners.<r>.op_args.<op>: {required, optional,
  // paths}). Lanes guessed keys from op names alone — `video` for media, a URL or
  // a /data path instead of an artifacts/ path — and five transcriptions died on
  // the worker in a day. A declared contract is shown in the description and
  // checked before anything is launched; a path argument joins inputs by itself.
  const contracts = new Map();
  for (const r of Object.values(runners))
    for (const [op, c] of Object.entries(r.op_args ?? {}))
      contracts.set(op, { required: c.required ?? [], optional: c.optional ?? [], paths: c.paths ?? [] });
  const contractText = (op) => {
    const c = contracts.get(op);
    const key = (k) => `${k}${c.required.includes(k) ? "*" : ""}${c.paths.includes(k) ? " (artifacts/ path)" : ""}`;
    return `${op} {${[...c.required, ...c.optional].map(key).join(", ")}}`;
  };
  const contractsLine = contracts.size
    ? ` Arguments (* required; a path argument is an artifacts/... path, uploaded and listed in inputs for you): ${[...contracts.keys()].map(contractText).join("; ")}.`
    : "";

  if (!callbackBase || !Object.keys(runners).length || !allOps.length) {
    ctx.needsConfig("set plugins.runners-gate.config: callback_base, bucket, and runners{job, ops}");
    return;
  }

  // -- durable job ledger: survives restarts, feeds the watchdog ------------

  const stateDir = path.join(ctx.paths.state, "runners-gate");
  fs.mkdirSync(stateDir, { recursive: true });
  // bundles are built here, on the data volume: in the system temp they sat
  // on the container's root disk — eight at once took 2.4 GB of a 30 GB disk
  // with 2.4 GB left, and a full root disk stops the whole server (2026-11-24).
  // A build cut short by a restart leaves its folder; those go at start
  const buildDir = path.join(stateDir, "tmp");
  fs.mkdirSync(buildDir, { recursive: true });
  for (const name of fs.readdirSync(buildDir))
    try {
      const p = path.join(buildDir, name);
      if (name.startsWith("rg-") && Date.now() - fs.statSync(p).mtimeMs > 6 * 3_600_000) fs.rmSync(p, { recursive: true, force: true });
    } catch {
      /* gone meanwhile */
    }
  const ledgerFile = path.join(stateDir, "jobs.json");
  let jobs = {};
  try {
    jobs = JSON.parse(fs.readFileSync(ledgerFile, "utf8"));
  } catch {
    /* first boot */
  }
  // compact, and whole or not at all: a write cut short left a ledger that
  // does not parse, and the next start would forget every pending job
  const persist = () => {
    fs.writeFileSync(`${ledgerFile}.tmp`, JSON.stringify(jobs));
    fs.renameSync(`${ledgerFile}.tmp`, ledgerFile);
  };

  // -- GCP auth via the VM's metadata server (no key files) -----------------

  // one token until five minutes before it expires: a cached bundle checks
  // hundreds of objects, each would have asked the metadata server again
  let token = { value: "", until: 0 };
  async function gcpToken() {
    if (token.value && Date.now() < token.until) return token.value;
    const res = await fetch(
      "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
      { headers: { "Metadata-Flavor": "Google" } },
    );
    if (!res.ok) throw new Error(`metadata token: HTTP ${res.status} (runners-gate is GCP-resident by design)`);
    const t = await res.json();
    token = { value: t.access_token, until: Date.now() + Math.max(0, (Number(t.expires_in) || 0) - 300) * 1000 };
    return t.access_token;
  }

  async function launchExecution(runnerName, jobId, op, args, inputs, deadlineMin) {
    const runner = runners[runnerName];
    const bucket = runner.bucket || defaultBucket;
    const spec = { job_id: jobId, op, args, inputs, bucket, callback_url: `${callbackBase}/api/v1/x/runners-gate/callback` };
    const res = await fetch(`https://run.googleapis.com/v2/${runner.job}:run`, {
      method: "POST",
      headers: { authorization: `Bearer ${await gcpToken()}`, "content-type": "application/json" },
      body: JSON.stringify({
        overrides: {
          containerOverrides: [{ env: [{ name: "RUNNER_JOB_SPEC", value: JSON.stringify(spec) }] }],
          timeout: `${deadlineMin * 60}s`,
        },
      }),
    });
    if (!res.ok) throw new Error(`Cloud Run :run HTTP ${res.status}: ${(await res.text()).slice(0, 300)}`);
    const lro = await res.json();
    return lro?.metadata?.name ?? null; // execution resource — what the watchdog polls
  }

  /**
   * What Cloud Run says about an execution: queued (not started), running,
   * succeeded, failed or cancelled — with the reason it gives. «running» used
   * to stand for everything that had not finished, so a run that never started
   * and one that was working looked the same.
   */
  async function executionState(execution) {
    const res = await fetch(`https://run.googleapis.com/v2/${execution}`, {
      headers: { authorization: `Bearer ${await gcpToken()}` },
    });
    if (!res.ok) return { state: "unknown", detail: `Cloud Run HTTP ${res.status}` };
    const e = await res.json();
    const done = (e.conditions ?? []).find((c) => c.type === "Completed");
    const detail = [done?.message, done?.reason].filter(Boolean).join(" — ") || undefined;
    if ((e.succeededCount ?? 0) > 0) return { state: "succeeded", detail };
    if ((e.cancelledCount ?? 0) > 0) return { state: "cancelled", detail };
    if ((e.failedCount ?? 0) > 0 || done?.state === "CONDITION_FAILED") return { state: "failed", detail };
    if (!e.startTime && !(e.runningCount > 0)) return { state: "queued", detail };
    return { state: "running", detail: e.runningCount > 0 ? `${e.runningCount} task(s) running` : detail };
  }

  /** Files a job wrote to the bucket under renders/<job>/ — what a lost callback would have listed. */
  async function listJobOutputs(job, jobId) {
    const bucket = job.bucket || defaultBucket;
    const url = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(bucket)}/o?prefix=${encodeURIComponent(`renders/${jobId}/`)}&fields=items(name)&maxResults=200`;
    const res = await fetch(url, { headers: { Authorization: `Bearer ${await gcpToken()}` } });
    if (!res.ok) throw new Error(`GCS list HTTP ${res.status}`);
    return ((await res.json()).items ?? []).map((o) => o.name).filter((n) => !n.endsWith("/"));
  }

  // -- waking the requester -------------------------------------------------

  /**
   * Last mile: the INSTANCE does not mount the bucket, so the gate pulls the
   * finished files into workspace artifacts itself — agents get paths they
   * can actually touch (and deliver with `message` media directly).
   */
  async function fetchOutputs(job, jobId) {
    const saved = [];
    const bucket = job.bucket || defaultBucket;
    for (const rel of job.outputs ?? []) {
      const dest = path.join(ctx.paths.workspaceArtifacts(job.workspace), "renders", jobId, path.basename(rel));
      await fs.promises.mkdir(path.dirname(dest), { recursive: true });
      const token = await gcpToken();
      const res = await fetch(
        `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(bucket)}/o/${encodeURIComponent(rel)}?alt=media`,
        { headers: { Authorization: `Bearer ${token}` } },
      );
      if (!res.ok) throw new Error(`GCS fetch ${rel}: HTTP ${res.status}`);
      await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(dest));
      saved.push({ rel: `artifacts/renders/${jobId}/${path.basename(rel)}`, object: rel, dest });
    }
    return saved;
  }

  /**
   * Way in, same last mile: inputs named `artifacts/...` are files in the
   * agent's workspace — the instance does not mount the bucket, so the gate
   * uploads them to `inbox/<jobId>/` and rewrites the spec to bucket paths.
   * Anything else passes through as an already-bucket-relative path.
   */
  async function stageInputs(workspace, jobId, bucket, inputs) {
    const staged = [];
    for (const item of inputs) {
      const rel = String(item);
      if (!rel.startsWith("artifacts/")) {
        staged.push(rel);
        continue;
      }
      const abs = path.join(ctx.paths.workspaceArtifacts(workspace), rel.slice("artifacts/".length));
      if (!fs.existsSync(abs) || !fs.statSync(abs).isFile())
        throw new Error(`input not found in workspace artifacts: ${rel}`);
      const dest = `inbox/${jobId}/${path.basename(abs)}`;
      const token = await gcpToken();
      const res = await fetch(
        `https://storage.googleapis.com/upload/storage/v1/b/${encodeURIComponent(bucket)}/o?uploadType=media&name=${encodeURIComponent(dest)}`,
        { method: "POST", headers: { Authorization: `Bearer ${token}` }, body: fs.createReadStream(abs), duplex: "half" },
      );
      if (!res.ok) throw new Error(`GCS upload ${rel}: HTTP ${res.status}`);
      staged.push(dest);
    }
    return staged;
  }

  // -- skill_script: a skill's own builder, run on the worker ---------------
  //
  // One bundle: the script's whole skill folder, the work folder, and every
  // /data/... file or folder the argv or the text files in those folders name
  // (two passes, so a manifest naming another manifest is followed). The
  // worker unpacks it under a private root and rebases /data/... paths.

  const DATA = ctx.paths.home;
  const REF = /(?<![\w.])\/data\/(?:workspaces|skills|home|tools)\/[^\s"'`)<>,;|]+/g;
  const TEXT = new Set([".json", ".txt", ".ass", ".srt", ".vtt", ".yaml", ".yml", ".csv", ".py", ".sh", ".md", ".mjs", ".js"]);
  const MAX_BUNDLE = 3 * 1024 ** 3;
  // a bundle is a script, its skill and its work folder — a few thousand
  // files at most; past this the walk stops instead of going on
  const MAX_BUNDLE_FILES = 20_000;

  const inside = (p, root) => {
    const r = path.relative(root, p);
    return r === "" || (!r.startsWith("..") && !path.isAbsolute(r));
  };

  /**
   * Every file under dir into `out`. Asynchronous and stopped at the limits:
   * the walk ran on the server's one thread, and a skill naming its team's
   * whole artifacts folder (400 thousand files) had it stat every one before
   * the size check said no — the instance stood still 4–5 minutes per
   * submission, back to back when the finishers rendered a batch (2026-11-24).
   */
  async function walk(dir, out, budget) {
    let entries;
    try {
      entries = await fs.promises.readdir(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const e of entries) {
      const p = path.join(dir, e.name);
      if (e.isSymbolicLink()) continue;
      if (e.isDirectory()) await walk(p, out, budget);
      else if (e.isFile() && !out.has(p)) {
        out.add(p);
        budget.bytes += (await fs.promises.stat(p).catch(() => ({ size: 0 }))).size;
        if (out.size > MAX_BUNDLE_FILES) throw new Error(`bundle would hold over ${MAX_BUNDLE_FILES} files (at ${dir}) — narrow cwd, and the /data folders your files name, to what this build needs`);
        if (budget.bytes > MAX_BUNDLE) throw new Error(`bundle would be over ${Math.round(MAX_BUNDLE / 1e9)} GB (at ${dir}) — narrow cwd, and the /data folders your files name, to what this build needs`);
      }
    }
  }

  function refsIn(text) {
    return (text.match(REF) ?? []).map((m) => m.replace(/[.:]+$/, "").replace(/\/+$/, ""));
  }

  // -- content cache: a media file goes to the bucket once ------------------
  //
  // A step's work folder holds every earlier version of the order: on
  // 2026-12-02 one master lay in five folders of the same bundle, a step
  // shipped 1–2 GB to use 50–300 MB, and the finishers uploaded 118 GB in
  // eleven hours, each step's results riding up again with the next one.
  // With bundle_cache on (the runner image must read cache_manifest), a
  // media file of a megabyte or more is kept once under cache/<sha256>; the
  // bundle carries the small files and a list of path → hash, and the worker
  // copies the rest out of its mounted bucket. A job's outputs are copied
  // into the cache inside the bucket, so they never come back up.
  const bundleCache = cfg.bundle_cache === true;
  // voice and sound stems are a few hundred KB each — a step carried 455 of
  // them (149 MB) in every bundle while its videos came from the cache
  const CACHE_MIN = 128_000;
  // the bucket's lifecycle deletes cache/ objects 7 days after they were
  // written; one older than this is written again before a job leans on it
  const CACHE_FRESH_MS = 5 * 86_400_000;
  /** path → { size, mtimeMs, sha }: a file is hashed again only when it changed */
  const hashMemo = new Map();
  /** bucket/sha → { created, checked } of objects seen in the cache */
  const cachedAt = new Map();
  const cacheable = (p, size) => size >= CACHE_MIN && !TEXT.has(path.extname(p).toLowerCase());
  const gcsObject = (bucket, name) => `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(bucket)}/o/${encodeURIComponent(name)}`;

  async function eachLimit(items, n, fn) {
    let next = 0;
    await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
      while (next < items.length) await fn(items[next++]);
    }));
  }

  /** sha256 of each file, hashed by sha256sum off the server's thread; a file that vanished meanwhile is left out. */
  async function hashFiles(list) {
    const out = new Map();
    const todo = [];
    for (const f of list) {
      const st = await fs.promises.stat(f).catch(() => null);
      if (!st?.isFile()) continue;
      const m = hashMemo.get(f);
      if (m && m.size === st.size && m.mtimeMs === st.mtimeMs) out.set(f, m.sha);
      else todo.push([f, st]);
    }
    const hash = async (chunk) => {
      // -z: one NUL-ended «<sha>  <name>» per file, names left unescaped
      const { stdout } = await run("sha256sum", ["-z", "--", ...chunk.map(([f]) => f)], { maxBuffer: 16 * 1024 * 1024 });
      const shas = stdout.split("\0").filter(Boolean).map((l) => l.slice(0, 64));
      if (shas.length !== chunk.length) throw new Error(`sha256sum gave ${shas.length} hashes for ${chunk.length} files`);
      chunk.forEach(([f, st], k) => {
        hashMemo.set(f, { size: st.size, mtimeMs: st.mtimeMs, sha: shas[k] });
        out.set(f, shas[k]);
      });
    };
    for (let i = 0; i < todo.length; i += 100) {
      const chunk = todo.slice(i, i + 100);
      try {
        await hash(chunk);
      } catch {
        // one file of a live folder gone between the walk and the hash: the rest one by one
        for (const one of chunk) await hash([one]).catch(() => {});
      }
    }
    if (hashMemo.size > 50_000) for (const k of [...hashMemo.keys()].slice(0, hashMemo.size - 40_000)) hashMemo.delete(k);
    return out;
  }

  /** Whether cache/<sha> is there and young enough to lean on (an hour's memory of a look). */
  async function inCache(bucket, sha) {
    const key = `${bucket}/${sha}`;
    const now = Date.now();
    const seen = cachedAt.get(key);
    if (seen && now - seen.checked < 3_600_000 && now - seen.created < CACHE_FRESH_MS) return true;
    const res = await fetch(`${gcsObject(bucket, `cache/${sha}`)}?fields=timeCreated`, { headers: { Authorization: `Bearer ${await gcpToken()}` } });
    if (res.status === 404) {
      await res.body?.cancel();
      return false;
    }
    if (!res.ok) throw new Error(`GCS cache check cache/${sha}: HTTP ${res.status}`);
    const created = Date.parse((await res.json()).timeCreated);
    if (!(now - created < CACHE_FRESH_MS)) return false;
    cachedAt.set(key, { created, checked: now });
    return true;
  }

  /** Puts a file under cache/<sha> unless it is there; the bytes it had to send. */
  async function ensureCached(bucket, sha, file, size) {
    if (await inCache(bucket, sha)) return 0;
    const res = await fetch(
      `https://storage.googleapis.com/upload/storage/v1/b/${encodeURIComponent(bucket)}/o?uploadType=media&name=${encodeURIComponent(`cache/${sha}`)}`,
      { method: "POST", headers: { Authorization: `Bearer ${await gcpToken()}` }, body: fs.createReadStream(file), duplex: "half" },
    );
    if (!res.ok) throw new Error(`GCS upload cache/${sha} (${file}): HTTP ${res.status}`);
    await res.body?.cancel();
    cachedAt.set(`${bucket}/${sha}`, { created: Date.now(), checked: Date.now() });
    return size;
  }

  /**
   * A finished job's outputs are already in the bucket: copy each into the
   * cache there (no bytes through the instance), and remember the hash of
   * every place it was written to, so the next step finds it cached.
   */
  async function cacheOutputs(bucket, saved, restored) {
    for (const s of saved) {
      const st = await fs.promises.stat(s.dest).catch(() => null);
      if (!st || !cacheable(s.dest, st.size)) continue;
      const sha = (await hashFiles([s.dest])).get(s.dest);
      if (!sha) continue;
      for (const to of restored.get(path.basename(s.dest)) ?? []) {
        const t = await fs.promises.stat(to).catch(() => null);
        if (t?.size === st.size) hashMemo.set(to, { size: t.size, mtimeMs: t.mtimeMs, sha });
      }
      if (await inCache(bucket, sha)) continue;
      let rewriteToken = "";
      do {
        const res = await fetch(
          `${gcsObject(bucket, s.object)}/rewriteTo/b/${encodeURIComponent(bucket)}/o/${encodeURIComponent(`cache/${sha}`)}${rewriteToken ? `?rewriteToken=${encodeURIComponent(rewriteToken)}` : ""}`,
          { method: "POST", headers: { Authorization: `Bearer ${await gcpToken()}` } },
        );
        if (!res.ok) throw new Error(`GCS rewrite ${s.object} → cache/${sha}: HTTP ${res.status}`);
        const r = await res.json();
        rewriteToken = r.done ? "" : r.rewriteToken;
      } while (rewriteToken);
      cachedAt.set(`${bucket}/${sha}`, { created: Date.now(), checked: Date.now() });
    }
  }

  async function buildBundle(workspace, jobId, bucket, a) {
    if (DATA !== "/data") throw new Error(`skill_script needs the instance home at /data (this one is ${DATA})`);
    const wsRoot = path.join(DATA, "workspaces", workspace);
    // the skill library is the workspace's own (specs/30) — never another workspace's
    const skillsRoot = ctx.paths.workspaceSkills(workspace);
    const artifacts = ctx.paths.workspaceArtifacts(workspace);
    const abs = (p) => (String(p).startsWith("artifacts/") ? path.join(artifacts, String(p).slice(10)) : String(p));
    // a skill's script (by its path in the library) or one the agent keeps in its own workspace
    const sc = String(a.script ?? "");
    const entry = sc.startsWith("/") ? sc : sc.startsWith("artifacts/") ? abs(sc) : path.join(skillsRoot, sc);
    const inSkills = inside(entry, skillsRoot);
    const entryStat = await fs.promises.stat(entry).catch(() => null);
    if (!(inSkills || inside(entry, wsRoot)) || !entryStat?.isFile())
      throw new Error(`script must be a file in the skill library (<skill>/scripts/<file>) or in this workspace (artifacts/...): ${a.script}`);
    const cwd = abs(a.cwd ?? "");
    if (!a.cwd || !inside(cwd, wsRoot) || !(await fs.promises.stat(cwd).catch(() => null))) throw new Error(`cwd must be an existing folder in this workspace (artifacts/...): ${a.cwd}`);
    // a whole artifacts folder, workspace or home is never a build's input: a
    // note in a skill («results go under /data/workspaces/<ws>/artifacts»)
    // shipped — or walked — everything the team ever made
    const tooWide = (r) =>
      [artifacts, wsRoot, path.join(DATA, "workspaces"), path.join(DATA, "home"), path.join(DATA, "tools"), path.join(DATA, "skills")].some((root) => inside(root, r));
    if (inside(artifacts, cwd)) throw new Error(`cwd must be a work folder inside artifacts/, not the whole of it: ${a.cwd}`);
    const argv = (Array.isArray(a.argv) ? a.argv : []).map((x) => abs(x));
    const outputs = (Array.isArray(a.outputs) ? a.outputs : []).map((o) => (path.isAbsolute(abs(o)) ? abs(o) : path.join(cwd, String(o))));
    for (const o of outputs) if (!inside(o, wsRoot)) throw new Error(`outputs must land in this workspace: ${o}`);
    const names = outputs.map((o) => path.basename(o));
    if (new Set(names).size !== names.length || names.includes("run.log")) throw new Error("output file names must be unique (and not run.log)");

    const files = new Set();
    const budget = { bytes: 0 };
    const skipped = new Set();
    if (inSkills) await walk(path.join(skillsRoot, path.relative(skillsRoot, entry).split(path.sep)[0]), files, budget);
    else files.add(entry);
    await walk(cwd, files, budget);
    let scan = [...argv.join("\n").matchAll(REF)].map((m) => m[0].replace(/[.:]+$/, "").replace(/\/+$/, ""));
    const scanned = new Set();
    for (let pass = 0; pass < 2; pass++) {
      for (const f of [...files]) {
        if (scanned.has(f) || !TEXT.has(path.extname(f).toLowerCase())) continue;
        scanned.add(f);
        try {
          if ((await fs.promises.stat(f)).size < 4_000_000) scan.push(...refsIn(await fs.promises.readFile(f, "utf8")));
        } catch {}
      }
      for (const r of new Set(scan)) {
        if (!inside(r, DATA)) continue;
        if (tooWide(r)) {
          skipped.add(r);
          continue;
        }
        const st = await fs.promises.stat(r).catch(() => null);
        if (!st) continue;
        if (st.isDirectory()) await walk(r, files, budget);
        else if (st.isFile() && !files.has(r)) {
          files.add(r);
          budget.bytes += st.size;
        }
      }
      scan = [];
    }
    if (budget.bytes > MAX_BUNDLE) throw new Error(`bundle would be ${Math.round(budget.bytes / 1e9)} GB — narrow cwd to the files this build needs`);

    // media through the cache: each distinct file sent once, ever
    const cached = [];
    let sent = 0;
    if (bundleCache) {
      const big = [];
      for (const f of files) {
        const st = await fs.promises.stat(f).catch(() => null);
        if (st?.isFile() && cacheable(f, st.size)) big.push([f, st.size]);
      }
      const shas = await hashFiles(big.map(([f]) => f));
      const once = new Map();
      for (const [f, size] of big) {
        const sha = shas.get(f);
        if (!sha) continue; // gone since the walk — tar would have skipped it too
        if (!once.has(sha)) once.set(sha, [f, size]);
        cached.push({ p: f.slice(1), sha, mtime: Math.floor(hashMemo.get(f).mtimeMs / 1000), size });
        files.delete(f);
      }
      await eachLimit([...once], 6, async ([sha, [f, size]]) => {
        sent += await ensureCached(bucket, sha, f, size);
      });
    }

    const tmp = await fs.promises.mkdtemp(path.join(buildDir, "rg-"));
    try {
      const list = path.join(tmp, "files.txt");
      await fs.promises.writeFile(list, [...files].map((f) => f.slice(1)).join("\n"));
      const tgz = path.join(tmp, "bundle.tgz");
      // a live work folder: a temp file listed a moment ago may be gone by now —
      // that failed the whole submission («Cannot stat»)
      await run("tar", ["-czf", tgz, "--ignore-failed-read", "-C", "/", "--files-from", list], { maxBuffer: 16 * 1024 * 1024 });
      const upload = async (dest, body) => {
        const res = await fetch(
          `https://storage.googleapis.com/upload/storage/v1/b/${encodeURIComponent(bucket)}/o?uploadType=media&name=${encodeURIComponent(dest)}`,
          { method: "POST", headers: { Authorization: `Bearer ${await gcpToken()}` }, body, duplex: "half" },
        );
        if (!res.ok) throw new Error(`GCS upload ${dest}: HTTP ${res.status}`);
        await res.body?.cancel();
      };
      const dest = `inbox/${jobId}/bundle.tgz`;
      await upload(dest, fs.createReadStream(tgz));
      const tgzBytes = (await fs.promises.stat(tgz)).size;
      const extra = {};
      if (cached.length) {
        extra.cache_manifest = `inbox/${jobId}/cache.json`;
        await upload(extra.cache_manifest, JSON.stringify(cached.map(({ p, sha, mtime }) => ({ p, sha, mtime }))));
      }
      return {
        args: { bundle: dest, ...extra, entry, argv, cwd, outputs, timeout_min: Number(a.timeout_min) > 0 ? Number(a.timeout_min) : 25 },
        inputs: [dest, ...(extra.cache_manifest ? [extra.cache_manifest] : [])],
        restore: Object.fromEntries(outputs.map((o) => [path.basename(o), o])),
        files: files.size + cached.length,
        mb: Math.round((tgzBytes + cached.reduce((s, c) => s + c.size, 0)) / 1e6),
        sentMb: cached.length ? Math.round((tgzBytes + sent) / 1e6) : null,
        skipped: [...skipped],
      };
    } finally {
      await fs.promises.rm(tmp, { recursive: true, force: true });
    }
  }

  function settleTracked(job) {
    if (!job.trackId) return;
    try {
      ctx.jobs?.settle?.(job.trackId, job.status === "done" ? { status: "succeeded" } : { status: "failed", error: job.error });
    } catch (e) {
      log.warn(`could not settle tracked job: ${e.message}`);
    }
  }

  async function finish(jobId, ok, detail) {
    const job = jobs[jobId];
    if (!job || job.status !== "pending") return; // callback and watchdog may race; first wins
    job.status = ok ? "done" : "failed";
    if (ok) job.outputs = detail.outputs ?? [];
    else job.error = detail.error ?? "unknown";
    persist();
    settleTracked(job);
    // the render's minutes belong to the task like any other paid tool — the
    // task page and the spend tables read them (price per minute is optional)
    try {
      const seconds = Math.max(1, Math.round((Date.now() - (job.createdAt ?? Date.now())) / 1000));
      const perMin = Number(cfg.price_per_min_usd ?? 0) || 0;
      ctx.usage?.record?.({
        workspace: job.workspace,
        agent: job.agent,
        kind: `runner:${job.runner}`,
        model: job.op,
        costUsd: (seconds / 60) * perMin,
        units: seconds,
        unit: "s",
        taskId: job.taskId ?? null,
      });
    } catch (e) {
      log.warn(`job ${jobId}: usage record failed: ${e.message}`);
    }
    let where = "";
    if (job.outputs?.length) {
      try {
        const saved = await fetchOutputs(job, jobId);
        where = `\nOutputs (already in your workspace artifacts):\n${saved.map((o) => `- ${o.rel}`).join("\n")}`;
        const restored = new Map();
        if (job.restore) {
          // skill_script: put each file back where the script writes it, so the
          // next step finds it in place; run.log is the gate's raw output
          const back = [];
          let tail = "";
          for (const s of saved) {
            const name = path.basename(s.dest);
            if (name === "run.log") tail = (await fs.promises.readFile(s.dest, "utf8")).slice(-1500);
            const to = job.restore[name];
            if (!to) continue;
            await fs.promises.mkdir(path.dirname(to), { recursive: true });
            // a render is tens of MB: copied on the server's thread it held it for seconds
            await fs.promises.copyFile(s.dest, to);
            back.push(to);
            restored.set(name, [to]);
          }
          where = `\nFiles are back where the script writes them:\n${back.map((o) => `- ${o}`).join("\n")}\nFull log (paste it whole where a gate asks for raw output): ${saved.find((s) => s.rel.endsWith("/run.log"))?.rel ?? "run.log"}${tail ? `\nLog tail:\n${tail}` : ""}`;
        }
        // after the wake below; a step submitted before this lands just sends the file
        if (bundleCache)
          setImmediate(() => cacheOutputs(job.bucket || defaultBucket, saved, restored).catch((e) => log.warn(`job ${jobId}: outputs not cached: ${e.message}`)));
      } catch (e) {
        log.warn(`job ${jobId}: output download failed: ${e.message}`);
        where = `\nOutputs are in the shared bucket (download to artifacts FAILED: ${e.message}):\n${job.outputs.map((o) => `- ${o}`).join("\n")}`;
      }
    }
    ctx.wakeAgent({
      workspace: job.workspace,
      agent: job.agent,
      key: `runner:${jobId}`,
      ...(job.sessionKey ? { sessionKey: job.sessionKey } : {}),
      prompt: ok
        ? `Runner job ${jobId} (${job.op} on ${job.runner}) finished successfully${detail?.note ? ` (${detail.note})` : ""}.${where}\nContinue the work that requested it${job.taskId ? ` (task ${job.taskId})` : ""}.`
        : `Runner job ${jobId} (${job.op} on ${job.runner}) FAILED: ${job.error}. Decide: retry with adjusted args, or report the blocker.`,
    });
  }

  // -- tools ----------------------------------------------------------------

  ctx.registerTool({
    name: "runner_submit",
    description:
      `Submit ONE heavy operation to a Cloud Run worker and END your run — you will be woken with the result (never poll, never wait in-run). Available ops: ${allOps.join(", ")}. Pass your source files as artifacts/... paths — the gate uploads them to the worker and downloads finished outputs back into artifacts/renders/<job>/ for you. A skill's own builder script (an assembler, a caption burner — anything that writes video) runs with op "skill_script", args {"script": "<skill>/scripts/<file>", "argv": [...], "cwd": "artifacts/<task>/<work folder>", "outputs": ["final.mp4", ...]}: the gate ships the script, its skill, the work folder and every /data file they name, and puts the outputs back where the script writes them, with the full log. Light work stays in your own shell.${contractsLine}`,
    schema: {
      op: z.string().describe(`operation name; one of: ${allOps.join(", ")} (or "probe" with an explicit runner)`),
      args: z.string().describe("JSON object of op arguments; reference source files by the SAME paths you list in inputs"),
      inputs: z.string().optional().describe("JSON array of input paths: artifacts/... (your workspace files — auto-uploaded) or bucket-relative paths from an earlier job"),
      runner: z.string().optional().describe(`explicit runner (${Object.keys(runners).join(", ")}) — only needed for "probe"`),
      deadline_min: z.number().optional().describe(`minutes before the watchdog declares the job dead (default ${DEFAULT_DEADLINE_MIN})`),
    },
    async handler(args, call) {
      if (!secret) return { content: [{ type: "text", text: "error: RUNNERS_GATE_CALLBACK_SECRET is not set" }] };
      const op = String(args.op ?? "");
      const runnerName = args.runner ? String(args.runner) : opToRunner.get(op);
      if (!runnerName || !runners[runnerName])
        return { content: [{ type: "text", text: `error: no runner serves op "${op}" — available: ${allOps.join(", ")}` }] };
      if (op !== "probe" && !runners[runnerName].ops.includes(op))
        return { content: [{ type: "text", text: `error: runner "${runnerName}" does not declare op "${op}"` }] };
      let parsedArgs, parsedInputs;
      try {
        parsedArgs = JSON.parse(String(args.args ?? "{}"));
        parsedInputs = args.inputs ? JSON.parse(String(args.inputs)) : [];
      } catch {
        return { content: [{ type: "text", text: "error: args/inputs must be valid JSON" }] };
      }
      const contract = contracts.get(op);
      if (contract) {
        const known = new Set([...contract.required, ...contract.optional]);
        const unknown = Object.keys(parsedArgs).filter((k) => !known.has(k) && !k.startsWith("_"));
        const missing = contract.required.filter((k) => parsedArgs[k] === undefined || parsedArgs[k] === "");
        if (unknown.length || missing.length)
          return {
            content: [{ type: "text", text: `error: ${contractText(op)} —${unknown.length ? ` unknown: ${unknown.join(", ")};` : ""}${missing.length ? ` missing: ${missing.join(", ")};` : ""} nothing was launched` }],
          };
        for (const k of contract.paths) {
          for (const v of [].concat(parsedArgs[k] ?? [])) {
            const path = String(v);
            if (/^https?:\/\//.test(path) || path.startsWith("/"))
              return { content: [{ type: "text", text: `error: ${op}.${k} must be an artifacts/... path — the gate uploads it to the worker; a URL or an absolute /data path does not reach it (${path}). Nothing was launched` }] };
            if (path.startsWith("artifacts/") && !parsedInputs.includes(path)) parsedInputs.push(path);
          }
        }
      }
      const deadlineMin = Number(args.deadline_min) > 0 ? Number(args.deadline_min) : DEFAULT_DEADLINE_MIN;
      const jobId = `rj-${Date.now().toString(36)}-${crypto.randomBytes(3).toString("hex")}`;
      try {
        const jobBucket = runners[runnerName].bucket || defaultBucket;
        let stagedInputs;
        let restore = null;
        let bundleNote = "";
        if (op === "skill_script") {
          const b = await buildBundle(call.workspace, jobId, jobBucket, parsedArgs);
          parsedArgs = b.args;
          stagedInputs = b.inputs;
          restore = b.restore;
          bundleNote = ` Bundle: ${b.files} files, ${b.mb} MB${b.sentMb !== null ? ` (${b.sentMb} MB sent now — the rest was already on the runner)` : ""}.${b.skipped.length ? ` Not shipped (a whole artifacts folder, workspace or home — name the folder the script needs instead): ${b.skipped.join(", ")}.` : ""}`;
        } else {
          stagedInputs = await stageInputs(call.workspace, jobId, jobBucket, parsedInputs);
          // args may reference the same artifacts/ paths — rewrite them in lockstep
          let argsJson = JSON.stringify(parsedArgs);
          parsedInputs.forEach((orig, i) => {
            if (String(orig).startsWith("artifacts/")) argsJson = argsJson.split(String(orig)).join(stagedInputs[i]);
          });
          parsedArgs = JSON.parse(argsJson);
        }
        const execution = await launchExecution(runnerName, jobId, op, parsedArgs, stagedInputs, deadlineMin);
        jobs[jobId] = {
          op,
          runner: runnerName,
          bucket: runners[runnerName].bucket || defaultBucket,
          workspace: call.workspace,
          agent: call.agent,
          sessionKey: call.sessionKey,
          taskId: call.taskId,
          execution,
          status: "pending",
          deadlineAt: Date.now() + deadlineMin * 60_000,
          createdAt: Date.now(),
          ...(restore ? { restore } : {}),
        };
        // the instance sees the job as the agent's pending work: a task waiting
        // on a render is not «left with nothing to come back to»
        try {
          jobs[jobId].trackId = ctx.jobs?.track?.({ workspace: call.workspace, agent: call.agent, taskId: call.taskId ?? null, sessionKey: call.sessionKey ?? null, runId: call.runId ?? null, externalId: jobId, model: op, label: `${op} on ${runnerName}` });
        } catch (e) {
          log.warn(`job ${jobId}: could not register it with the instance: ${e.message}`);
        }
        persist();
        log.info(`job ${jobId} (${op} → ${runnerName}) launched for @${call.agent}`);
        return {
          content: [
            {
              type: "text",
              text: `submitted: job ${jobId} (${op} → ${runnerName}).${bundleNote} END this run now — you will be woken when it finishes (deadline ${deadlineMin} min).`,
            },
          ],
        };
      } catch (err) {
        return { content: [{ type: "text", text: `error: launch failed — ${err.message}` }] };
      }
    },
  });

  ctx.registerTool({
    name: "runner_status",
    description: "Check one runner job by id (manual reconciliation — normally the wakeup finds you first).",
    schema: { job_id: z.string() },
    async handler(args) {
      const job = jobs[String(args.job_id)];
      if (!job) return { content: [{ type: "text", text: `error: unknown job id — a finished job is kept ${LEDGER_TTL_DAYS} days; its outputs are where it put them (artifacts/renders/<job>/, or a script's own output paths), named in the message that woke you` }] };
      // the execution as Cloud Run sees it now: queued vs running vs gone
      let execution = null;
      if (job.status === "pending" && job.execution)
        execution = await executionState(job.execution).catch((e) => ({ state: "unknown", detail: e.message }));
      return { content: [{ type: "text", text: JSON.stringify({ id: args.job_id, ...job, ...(execution ? { execution } : {}), ...(job.status === "pending" ? { note: "you are woken when it ends or its deadline passes — no need to keep checking" } : {}) }) }] };
    },
  });

  // -- callback route: the fast path ---------------------------------------

  const app = new ctx.Hono();
  app.post("/callback", async (c) => {
    const raw = await c.req.text();
    const sig = c.req.header("x-runner-signature") ?? "";
    const expected = crypto.createHmac("sha256", secret).update(raw).digest("hex");
    const a = Buffer.from(sig), b = Buffer.from(expected);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return c.json({ error: "bad signature" }, 403);
    let body;
    try {
      body = JSON.parse(raw);
    } catch {
      return c.json({ error: "bad json" }, 400);
    }
    if (!body.job_id || !jobs[body.job_id]) return c.json({ error: "unknown job" }, 404);
    await finish(String(body.job_id), body.ok === true, { outputs: body.outputs, error: body.error });
    return c.json({ ok: true });
  });
  ctx.registerRoute(app);

  // -- watchdog: the truth path (hook AND polling, never hook alone) --------

  const timer = setInterval(() => {
    void (async () => {
      for (const [id, job] of Object.entries(jobs)) {
        if (job.status !== "pending") continue;
        // long past its deadline (a gate restart, an older gate that never
        // closed it): the work moved on — close it in the ledger, wake nobody
        if (Date.now() - job.deadlineAt > STALE_AFTER_MS) {
          job.status = "failed";
          job.error = "closed by the watchdog long after its deadline — nobody was woken";
          persist();
          settleTracked(job);
          log.warn(`job ${id}: closed quietly, ${Math.round((Date.now() - job.deadlineAt) / 3_600_000)}h past its deadline`);
          continue;
        }
        let live = null;
        try {
          live = job.execution ? await executionState(job.execution) : null;
        } catch (err) {
          log.warn(`watchdog poll failed for ${id}: ${err.message}`);
        }
        if (live) {
          job.live = live.state; // what runner_status shows between polls
          if (live.state === "failed" || live.state === "cancelled") {
            await finish(id, false, { error: `Cloud Run execution ${live.state}${live.detail ? `: ${live.detail}` : ""} (no callback received)` });
            continue; // the rest of the ledger still gets its check
          }
          if (live.state === "succeeded") {
            // finished but the callback never came — it used to wait for it
            // forever, past the deadline too: a montage sat «pending» half an
            // hour while two agents kept checking on it
            job.succeededAt ??= Date.now();
            if (Date.now() - job.succeededAt < CALLBACK_GRACE_MS) continue;
            try {
              const outputs = await listJobOutputs(job, id);
              if (outputs.length) await finish(id, true, { outputs, note: "the worker's callback never arrived — outputs taken from the bucket" });
              else await finish(id, false, { error: "Cloud Run says the execution succeeded, but it wrote no outputs and never called back" });
            } catch (err) {
              await finish(id, false, { error: `execution succeeded without a callback, and its outputs could not be listed: ${err.message}` });
            }
            continue;
          }
        }
        if (Date.now() > job.deadlineAt)
          await finish(id, false, {
            error: `deadline exceeded (${Math.round((job.deadlineAt - job.createdAt) / 60000)} min)${live ? ` — Cloud Run still reports it ${live.state}${live.detail ? ` (${live.detail})` : ""}` : ""}; treat as hung`,
          });
      }
      const cutoff = Date.now() - LEDGER_TTL_DAYS * 86_400_000;
      let dirty = false;
      for (const [id, job] of Object.entries(jobs))
        if (job.status !== "pending" && job.createdAt < cutoff) {
          delete jobs[id];
          dirty = true;
        }
      if (dirty) persist();
    })();
  }, WATCH_INTERVAL_MS);
  timer.unref?.();
  ctx.onShutdown(() => clearInterval(timer));

  // -- dashboard stat tile: running workers + bucket usage ------------------
  // (guarded: older hosts don't have registerStat yet)

  if (typeof ctx.registerStat === "function" && defaultBucket) {
    let bucketCache = { at: 0, gb: null };
    const bucketUsedGb = async () => {
      if (Date.now() - bucketCache.at < 300_000) return bucketCache.gb;
      const token = await gcpToken();
      let bytes = 0;
      let pageToken = "";
      // cap the walk: a bucket with >50k objects reports a lower bound
      for (let page = 0; page < 50; page++) {
        const url = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(defaultBucket)}/o?fields=items(size),nextPageToken&maxResults=1000${pageToken ? `&pageToken=${pageToken}` : ""}`;
        const res = await fetch(url, { headers: { Authorization: `Bearer ${token}` } });
        if (!res.ok) throw new Error(`GCS list HTTP ${res.status}`);
        const data = await res.json();
        for (const o of data.items ?? []) bytes += Number(o.size ?? 0);
        pageToken = data.nextPageToken ?? "";
        if (!pageToken) break;
      }
      bucketCache = { at: Date.now(), gb: Math.round((bytes / 1e9) * 10) / 10 };
      return bucketCache.gb;
    };
    ctx.registerStat(async () => {
      const running = Object.values(jobs).filter((j) => j.status === "pending").length;
      let sub;
      try {
        sub = `bucket ${await bucketUsedGb()} GB used`;
      } catch {
        sub = `bucket ${defaultBucket}`;
      }
      return [{ label: "Runners", value: running, sub }];
    });
  }

  const pending = Object.values(jobs).filter((j) => j.status === "pending").length;
  log.info(
    `runners-gate active: ${Object.keys(runners).length} runner(s), ${allOps.length} op(s)${pending ? `, ${pending} pending job(s) resumed` : ""}`,
  );
}
