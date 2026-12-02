// Type I swarm: fast, deterministic lanes with no model in the loop.
//
// Every claim is an authority value read through the helix pin table (label, length,
// located-at, same-as), so nothing needs a reader or a gate: the verifier re-reads the same
// pin and either agrees or refuses. Lanes stream page ids from public authorities and post one
// RNA per page. Each checkpoint commits the receipts sealed since the last one as a bundle
// under type1/open/ on refs/type1/receipts, which a plain clone does not fetch, and the lane
// cursors and Merkle manifest on the branch; every 10,000 open receipts fold into a sealed
// type1/bundles/ shard (runner/bundle.mjs).
//
// Commits go through one `git fast-import` stream, so run it in a dedicated clone: the
// refs move but the working tree does not.
//
//   HELIX_EDITOR_SEED=... node runner/type1.mjs --lanes uniprot,pdb,pmid,chebi,hgnc \
//     --concurrency 256 --target 1000000 --hours 12 --pmid-rate 8 [--push origin]
import { createHash, createPrivateKey, createPublicKey, hkdfSync, sign } from "node:crypto";
import { execFile, spawn } from "node:child_process";
import { mkdirSync, existsSync, readFileSync, appendFileSync, renameSync, readdirSync, rmSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { SHARD, manifestOf, pack, unpack } from "./bundle.mjs";

const run = promisify(execFile);
const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const BASE = process.env.HELIX_BASE ?? "https://getwetware.xyz";
const UA = { "User-Agent": "helix-3-type1/1" };
const arg = (k, d) => {
  const i = process.argv.indexOf("--" + k);
  return i > 0 ? process.argv[i + 1] : d;
};
const LANES = arg("lanes", "uniprot,pdb,pmid,chebi,hgnc").split(",");
const PMID_RATE = Number(arg("pmid-rate", 8));
const CONC = Number(arg("concurrency", 16));
const TARGET = Number(arg("target", 1e6));
const DEADLINE = Date.now() + Number(arg("hours", 12)) * 3600e3;
const PUSH = arg("push", process.env.HELIX_PUSH_URL ?? "");
const READ = "fulltext-claim-checked";
const STATE = join(ROOT, "type1", "state.json");
const RETRY_FILE = process.env.TYPE1_RETRY ?? join(ROOT, "..", "type1-retry.txt");

export function jcs(v) {
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return "[" + v.map(jcs).join(",") + "]";
  const keys = Object.keys(v).filter((k) => v[k] !== undefined).sort((a, b) => {
    for (let i = 0; i < Math.min(a.length, b.length); i++) {
      const d = a.charCodeAt(i) - b.charCodeAt(i);
      if (d) return d;
    }
    return a.length - b.length;
  });
  return "{" + keys.map((k) => JSON.stringify(k) + ":" + jcs(v[k])).join(",") + "}";
}
const sha = (s) => createHash("sha256").update(s).digest();
const master = Buffer.from(process.env.HELIX_EDITOR_SEED ?? "", "base64url");
if (master.length !== 32) throw new Error("HELIX_EDITOR_SEED must be a 32-byte base64url seed");
// Type I is its own scribe, derived like a campaign's (runner/transcribe.mjs HELIX_SCRIBE_ID)
const seed = Buffer.from(hkdfSync("sha256", master, "helix-3/scribe/1", process.env.TYPE1_SCRIBE_ID ?? "type1", 32));
const sk = createPrivateKey({
  key: Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), seed]),
  format: "der",
  type: "pkcs8",
});
const editor = createPublicKey(sk).export({ format: "der", type: "spki" }).subarray(-32).toString("base64url");
const signObj = (x) => sign(null, sha(jcs(x)), sk).toString("base64url");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pointer = (doc, path) =>
  path.split("/").slice(1).reduce((cur, p) => (cur == null ? undefined : cur[p.replace(/~1/g, "/").replace(/~0/g, "~")]), doc);

// The helix pin table rows each lane uses (endpoint/src/lib/pins.ts).
const PIN = {
  "hgnc:label": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/name"],
  "hgnc:located-at": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/location"],
  "hgnc:same-as": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/ensembl_gene_id"],
  "uniprot:label": ["https://rest.uniprot.org/uniprotkb/{ref}.json", "/proteinDescription/recommendedName/fullName/value"],
  "uniprot:length": ["https://rest.uniprot.org/uniprotkb/{ref}.json", "/sequence/length"],
  "pdb:label": ["https://data.rcsb.org/rest/v1/core/entry/{ref}", "/struct/title"],
  "chebi:label": ["https://www.ebi.ac.uk/chebi/backend/api/public/compound/{ref}/", "/name"],
  "pmid:label": [
    "https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=EXT_ID:{ref}%20AND%20SRC:MED&format=json&resultType=core",
    "/resultList/result/0/title",
  ],
};
const PREDICATES = {
  hgnc: ["label", "located-at", "same-as"], uniprot: ["label", "length"], pdb: ["label"], pmid: ["label"], chebi: ["label"],
};

// The literal grammar of endpoint/src/lib/model.ts, checked before posting so a value the
// network would refuse costs no request.
const LIT = {
  label: (v) => /^[^`<>\[\]|\n]{1,300}$/.test(v) && ![...v].some((ch) => ch.codePointAt(0) < 0x20 || ch.codePointAt(0) === 0x7f),
  "located-at": (v) => /^[0-9XY]{1,2}[pq][0-9.]+$/.test(v),
  length: (v) => /^[1-9][0-9]*$/.test(v),
  "same-as": (v) => /^ENSG[0-9]{11}$/.test(v),
};

// Requests per second per authority, below each service's published fair-use limit.
const HOST_RATE = { "rest.uniprot.org": 8, "www.ebi.ac.uk/chebi": 8, "www.ebi.ac.uk/europepmc": 8, "rest.genenames.org": 8, "data.rcsb.org": 15 };
const hostNext = {};
const LANE_HOST = { uniprot: "rest.uniprot.org", chebi: "www.ebi.ac.uk/chebi", pmid: "www.ebi.ac.uk/europepmc", hgnc: "rest.genenames.org", pdb: "data.rcsb.org" };
function hostKey(url) {
  const u = new URL(url);
  return u.host in HOST_RATE ? u.host : u.host + "/" + u.pathname.split("/")[1];
}
async function polite(url) {
  const key = hostKey(url);
  const rate = HOST_RATE[key];
  if (!rate) return;
  const at = Math.max(Date.now(), hostNext[key] ?? 0);
  hostNext[key] = at + 1000 / rate;
  await sleep(at - Date.now());
}

async function getJson(url, headers = {}, tries = 4) {
  for (let i = 0; i < tries; i++) {
    await polite(url);
    try {
      const r = await fetch(url, { headers: { Accept: "application/json", ...UA, ...headers }, redirect: "manual" });
      if (r.status === 200) return await r.json();
      if (r.status === 404 || r.status === 400) return null;
    } catch {}
    await sleep(1000 * 2 ** i);
  }
  // Unreachable, not absent: cool the authority down and let the caller keep the id for later.
  hostNext[hostKey(url)] = Math.max(hostNext[hostKey(url)] ?? 0, Date.now() + 120e3);
  return undefined;
}

// ---- lanes: async generators of page ids ------------------------------------------------
// Lane cursors live in the branch, not the working tree (fast-import never checks out).
const state = await run("git", ["show", "HEAD:type1/state.json"], { cwd: ROOT })
  .then((r) => JSON.parse(r.stdout))
  .catch(() => (existsSync(STATE) ? JSON.parse(readFileSync(STATE, "utf8")) : {}));

async function* pmidLane() {
  let cursor = state.pmidCursor ?? "*";
  const q = encodeURIComponent("SRC:MED AND PUB_YEAR:[2000 TO 2026] AND HAS_ABSTRACT:Y");
  for (;;) {
    const d = await getJson(
      `https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=${q}&format=json&resultType=idlist&pageSize=1000&cursorMark=${encodeURIComponent(cursor)}`,
    );
    // Europe PMC unreachable is not the end of the list: wait out the cooldown and ask again.
    if (d === undefined) { await sleep(60e3); continue; }
    const rows = d?.resultList?.result ?? [];
    if (!rows.length) return;
    const next = d.nextCursorMark;
    const hits = rows.filter((r) => r.pmid);
    for (let i = 0; i < hits.length; i++) yield { id: "pmid:" + hits[i].pmid, mark: i === hits.length - 1 ? { pmidCursor: next } : null };
    if (!hits.length) yield { id: null, mark: { pmidCursor: next } };
    cursor = next;
  }
}
async function* pdbLane() {
  const ids = (await getJson("https://data.rcsb.org/rest/v1/holdings/current/entry_ids")) ?? [];
  for (let i = state.pdbAt ?? 0; i < ids.length; i++) yield { id: "pdb:" + ids[i], mark: { pdbAt: i + 1 } };
}
async function* uniprotLane() {
  const r = await fetch(
    "https://rest.uniprot.org/uniprotkb/stream?format=list&query=" + encodeURIComponent("reviewed:true"),
    { headers: UA },
  );
  const ids = (await r.text()).split("\n").filter(Boolean);
  for (let i = state.uniprotAt ?? 0; i < ids.length; i++) yield { id: "uniprot:" + ids[i], mark: { uniprotAt: i + 1 } };
}
async function* hgncLane() {
  const d = await getJson("https://rest.genenames.org/search/status:Approved");
  const ids = (d?.response?.docs ?? []).map((x) => x.hgnc_id.replace(/^HGNC:/, ""));
  for (let i = state.hgncAt ?? 0; i < ids.length; i++) yield { id: "hgnc:" + ids[i], mark: { hgncAt: i + 1 } };
}
async function* chebiLane() {
  for (let n = (state.chebiAt ?? 0) + 1; n <= 300000; n++) yield { id: "chebi:" + n, mark: { chebiAt: n } };
}
// Ids a previous run could not reach; taken over at start so new failures append afresh. A taken
// file is removed only once every id in it has settled, so a killed run leaves it to the next.
async function* retryLane() {
  const dir = dirname(RETRY_FILE), base = basename(RETRY_FILE);
  if (existsSync(RETRY_FILE)) renameSync(RETRY_FILE, RETRY_FILE + "." + Date.now());
  const taken = readdirSync(dir).filter((f) => f.startsWith(base + ".")).map((f) => join(dir, f));
  const ids = new Set(taken.flatMap((f) => readFileSync(f, "utf8").split("\n").filter(Boolean)));
  for (const id of ids) yield { id, mark: null };
  yield { id: null, mark: null, drained: () => taken.forEach((f) => rmSync(f, { force: true })) };
}

const LANE_FNS = {
  retry: retryLane, pmid: pmidLane, pdb: pdbLane, uniprot: uniprotLane, hgnc: hgncLane, chebi: chebiLane };

// The verifier asks OpenAlex about every paper (the retraction gate), so the paper lane is paced.
let pmidNext = 0;
async function pace(id) {
  if (!id.startsWith("pmid:")) return;
  const now = Date.now();
  pmidNext = Math.max(pmidNext + 1000 / PMID_RATE, now);
  if (pmidNext > now) await sleep(pmidNext - now);
}

// ---- acknowledgement: a lane cursor advances only over settled ids ----------------------
// Each yielded id takes the next sequence number in its lane. An id is settled when it sealed
// (its commit is in the fast-import stream ahead of any state.json), was refused for good, or is
// durably in RETRY_FILE. state only takes a lane's mark once every id up to it has settled, so a
// crash between yield and seal leaves the id ahead of the cursor, never behind it.
const acks = {};
function enqueue(lane, item) {
  const q = (acks[lane] ??= { next: 0, low: 0, done: new Set(), items: new Map() });
  const seq = q.next++;
  q.items.set(seq, item);
  return () => {
    q.done.add(seq);
    while (q.done.has(q.low)) {
      const it = q.items.get(q.low);
      if (it.mark) Object.assign(state, it.mark);
      it.drained?.();
      q.done.delete(q.low);
      q.items.delete(q.low++);
    }
  };
}

// Round-robin over the lanes, so every authority shares the load.
async function* ids() {
  const lanes = LANES.map((l) => ({ name: l, gen: LANE_FNS[l]() }));
  while (lanes.length) {
    for (let i = 0; i < lanes.length; i++) {
      // A paced lane with a full queue sits this round out instead of parking workers.
      const name = lanes[i].name;
      const busy = (name === "pmid" ? pmidNext : 0) - Date.now() > 2000 || (hostNext[LANE_HOST[name]] ?? 0) - Date.now() > 10e3;
      if (busy && lanes.length > 1) { if (i === lanes.length - 1) await sleep(50); continue; }
      const { value, done } = await lanes[i].gen.next();
      if (done) { lanes.splice(i--, 1); continue; }
      const ack = enqueue(name, value);
      // a marker with no page (an empty Europe PMC page, a drained retry file) settles at once
      if (value.id === null) ack();
      else yield { id: value.id, ack };
    }
  }
}

// ---- one page ---------------------------------------------------------------------------
const RETRY = new Set(["stale_parent", "replay", "expired", "unavailable"]);
const stats = { sealed: 0, claims: 0, tautology: 0, refused: {}, errors: 0, started: Date.now() };

// The authority's own version of the record, so a pin says which release it read.
const RELEASE = {
  uniprot: (d) => d?.entryAudit?.entryVersion && `UniProtKB entryVersion ${d.entryAudit.entryVersion}`,
  pdb: (d) => {
    const a = d?.rcsb_accession_info;
    return a?.revision_date && `PDB revision ${a.major_revision}.${a.minor_revision} ${a.revision_date.slice(0, 10)}`;
  },
  chebi: (d) => d?.modified_on && `ChEBI modified_on ${d.modified_on.slice(0, 10)}`,
  hgnc: (d) => d?.response?.docs?.[0]?.date_modified && `date_modified ${d.response.docs[0].date_modified.slice(0, 10)}`,
  pmid: (d) => d?.resultList?.result?.[0]?.dateOfRevision && `Europe PMC dateOfRevision ${d.resultList.result[0].dateOfRevision}`,
};
const releaseOf = (ns, doc) => RELEASE[ns]?.(doc) || "current";

async function claimsFor(id) {
  const [ns, ref] = id.split(/:(.*)/s);
  const docs = new Map();
  const claims = [];
  for (const predicate of PREDICATES[ns]) {
    const [tpl, field] = PIN[ns + ":" + predicate];
    const url = tpl.replace("{ref}", ref);
    if (!docs.has(url)) docs.set(url, await getJson(url));
    if (docs.get(url) === undefined) return undefined;
    const value = pointer(docs.get(url), field);
    if ((typeof value !== "string" && typeof value !== "number") || !LIT[predicate](String(value))) {
      if (predicate === "label") return null;
      continue;
    }
    const object = predicate === "same-as" ? { id: "ensembl:" + value } : { lit: String(value) };
    claims.push({
      subject: id,
      predicate,
      object,
      strand: "template",
      pin: { source: ns, release: releaseOf(ns, docs.get(url)), url, field, digest: "sha256:" + sha(jcs(value)).toString("hex") },
      read: READ,
    });
  }
  return claims;
}

async function seal(id) {
  const page = await fetch(`${BASE}/wiki/${id}`, { headers: { Accept: "application/json", ...UA } });
  if (page.status === 200) return { code: "tautology" };
  let claims = await claimsFor(id);
  if (claims === undefined) return { code: "unreachable" };
  if (!claims || !claims.length) return { code: "no_authority_value" };
  // one key per (page, claims), the same on every attempt: a retried post settles once
  const key = sha(jcs([id, claims])).toString("hex").slice(0, 32);
  for (let attempt = 1; attempt <= 5; attempt++) {
    try {
      const first = await fetch(`${BASE}/wiki/${id}`, { method: "POST", headers: UA });
      if (first.status !== 402) {
        if (first.status >= 500 || first.status === 429) throw new Error("offer " + first.status);
        return { code: "offer_" + first.status };
      }
      const offer = JSON.parse(Buffer.from(first.headers.get("PAYMENT-REQUIRED"), "base64").toString("utf8"));
      const info = offer.extensions["helix-page"].info;
      const rna = { id: info.id, editor, parent: info.parent, append: claims, key, nonce: info.nonce, expires: info.expires };
      const payload = {
        x402Version: 2,
        resource: offer.resource,
        accepted: offer.accepts[0],
        payload: { rna, sig: signObj(rna) },
        extensions: { "helix-page": { info: { ...info, key: rna.key } }, "payment-identifier": { info: { required: true, id: rna.key } } },
      };
      const res = await fetch(`${BASE}/wiki/${id}`, {
        method: "POST",
        headers: { ...UA, "PAYMENT-SIGNATURE": Buffer.from(JSON.stringify(payload)).toString("base64") },
      });
      const body = await res.text();
      if (res.status === 200) {
        const pr = res.headers.get("PAYMENT-RESPONSE");
        return { code: "sealed", rna, root: res.headers.get("Helix-Root"), receipt: pr ? JSON.parse(Buffer.from(pr, "base64").toString("utf8")) : null };
      }
      let code = null;
      try { code = JSON.parse(body).code; } catch {}
      if (code === "duplicate") return { code: "tautology" };
      if (!RETRY.has(code) && res.status < 500 && res.status !== 429) return { code: code ?? "http_" + res.status };
    } catch (e) {
      if (attempt === 5) return { code: "network" };
    }
    await sleep(1500 * attempt + Math.random() * 1500);
  }
  return { code: "gave_up" };
}

// ---- commits: one per checkpoint, through one fast-import stream ----------------------
const git = (...a) => run("git", a, { cwd: ROOT, maxBuffer: 1 << 26 });
const who = async (k) => (await git("config", k)).stdout.trim();
const ident = `${await who("user.name")} <${await who("user.email")}>`;
let tip = (await git("rev-parse", "HEAD")).stdout.trim();
const BRANCH = (await git("rev-parse", "--abbrev-ref", "HEAD")).stdout.trim();
const fi = spawn("git", ["fast-import", "--quiet", "--done"], { cwd: ROOT, stdio: ["pipe", "pipe", "inherit"] });
// fast-import echoes a `progress` line once every command before it has run, so a progress
// after a checkpoint answers when the packfile and refs are on disk.
const waiting = new Map();
let fiOut = "", fiDead = null, barriers = 0;
fi.stdout.on("data", (d) => {
  fiOut += d;
  for (let i; (i = fiOut.indexOf("\n")) >= 0; fiOut = fiOut.slice(i + 1)) {
    const line = fiOut.slice(0, i);
    waiting.get(line)?.resolve();
    waiting.delete(line);
  }
});
fi.on("close", (c) => {
  fiDead = new Error("fast-import exited " + c);
  for (const w of waiting.values()) w.reject(fiDead);
  waiting.clear();
});
function checkpoint() {
  if (fiDead) return Promise.reject(fiDead);
  const token = `progress type1 checkpoint ${++barriers}`;
  return new Promise((resolve, reject) => {
    waiting.set(token, { resolve, reject });
    fi.stdin.write(`checkpoint\n\n${token}\n\n`);
  });
}
const RECEIPTS = process.env.TYPE1_RECEIPTS_REF ?? "refs/type1/receipts";
const receiptsTip = (await git("rev-parse", "-q", "--verify", RECEIPTS).catch(() => ({ stdout: "" }))).stdout.trim();
const data = (b) => Buffer.concat([Buffer.from(`data ${b.length}\n`), b, Buffer.from("\n")]);
const from = { [`refs/heads/${BRANCH}`]: tip, [RECEIPTS]: receiptsTip };
function emit(ref, message, ops) {
  const parts = [Buffer.from(`commit ${ref}\ncommitter ${ident} ${Math.floor(Date.now() / 1000)} +0000\n`),
    data(Buffer.from(message)), Buffer.from(from[ref] ? `from ${from[ref]}\n` : "")];
  for (const op of ops) {
    if (op.bytes) parts.push(Buffer.from(`M 100644 inline ${op.path}\n`), data(op.bytes));
    else parts.push(Buffer.from(`D ${op.path}\n`));
  }
  fi.stdin.write(Buffer.concat([...parts, Buffer.from("\n")]));
  from[ref] = null;
}
// web contract §19: a Type 1 step is committed by its own hash, which depends only on what it
// joined (the parent root, the RNA, the new root), never on the run around it.
const raw32 = (h) => (/^[0-9a-f]{64}$/.test(h ?? "") ? Buffer.from(h, "hex") : sha(String(h ?? "")));
const stepId = (out) =>
  sha(Buffer.concat([Buffer.from("step1"), sha(jcs(out.rna)), raw32(out.rna.parent), raw32(out.root)])).toString("hex");

const MANIFEST = "type1/manifest.json";
const blob = async (ref, path) =>
  (await run("git", ["cat-file", "blob", `${ref}:${path}`], { cwd: ROOT, encoding: "buffer", maxBuffer: 1 << 28 })).stdout;
let manifest = await blob(`refs/heads/${BRANCH}`, MANIFEST).then((b) => JSON.parse(b), () => ({ ref: RECEIPTS, ...manifestOf([]) }));
const fresh = [];
function commit(id, out) {
  fresh.push({ page: id, root: out.root, step: stepId(out), receipt: out.receipt, rna: out.rna });
}
// The receipts since the last checkpoint become one open bundle; once the open bundles hold a
// shard between them they are replaced by sealed shards in the same commit, so the tree, the
// manifest and the cursors always move together. `recs` is a snapshot and the manifest it
// returns is a new one: neither `fresh` nor `manifest` changes until the commit is on disk.
async function bundleOps(recs) {
  const ops = [];
  const bundles = [...manifest.bundles];
  let open = [...manifest.open];
  if (!recs.length) return { ops, next: manifest };
  if (open.reduce((n, e) => n + e.count, 0) + recs.length < SHARD) {
    const { entry, bytes } = pack(recs, "type1/open");
    open.push(entry);
    ops.push({ path: entry.file, bytes });
  } else {
    const all = [];
    for (const e of open) all.push(...unpack(e, await blob(RECEIPTS, e.file)));
    all.push(...recs);
    for (const e of open) ops.push({ path: e.file });
    while (all.length >= SHARD) {
      const { entry, bytes } = pack(all.splice(0, SHARD));
      bundles.push(entry);
      ops.push({ path: entry.file, bytes });
    }
    open = [];
    if (all.length) {
      const { entry, bytes } = pack(all, "type1/open");
      open.push(entry);
      ops.push({ path: entry.file, bytes });
    }
  }
  return { ops, next: { ...manifest, ...manifestOf(bundles, open) } };
}
let pushing = false;
async function push(final = false) {
  if (pushing) return;
  pushing = true;
  try {
    mkdirSync(dirname(STATE), { recursive: true });
    // Taken together before any await: workers commit() then ack() with no await between, so
    // every id this state's cursors have passed that sealed has its receipt in these n.
    const n = fresh.length;
    const recs = fresh.slice(0, n);
    const stateSnap = JSON.stringify(state, null, 2) + "\n";
    const { ops, next } = await bundleOps(recs);
    const msg = `type1: ${n} sealed, ${stats.sealed} this run, ${next.count} receipts\n\nroot ${next.root}\n`;
    // receipts first: the branch's manifest never names a bundle the receipts ref lacks
    if (ops.length) emit(RECEIPTS, msg, ops);
    emit(`refs/heads/${BRANCH}`, msg, [
      { path: MANIFEST, bytes: Buffer.from(JSON.stringify(next, null, 2) + "\n") },
      { path: "type1/state.json", bytes: Buffer.from(stateSnap) },
    ]);
    await checkpoint();
    // Only now are they on disk; on any throw above they stay in fresh for the next push.
    fresh.splice(0, n);
    manifest = next;
    if (final) {
      const closed = new Promise((r) => fi.on("close", r));
      fi.stdin.end("done\n");
      await closed;
    }
    if (PUSH) await git("push", "-q", PUSH, `${RECEIPTS}:${RECEIPTS}`, `${BRANCH}:main`);
  } catch (e) {
    appendFileSync(join(ROOT, "..", "type1-errors.log"), "push: " + String(e).slice(0, 400) + "\n");
  }
  pushing = false;
}

function report() {
  const mins = (Date.now() - stats.started) / 60e3;
  console.log(JSON.stringify({ t: new Date().toISOString(), ...stats, perMin: +(stats.sealed / mins).toFixed(1) }));
}

// ---- main -------------------------------------------------------------------------------
const source = ids();
let stop = null;
async function worker() {
  for (;;) {
    if (stats.sealed >= TARGET) stop ??= "target";
    if (Date.now() > DEADLINE) stop ??= "hours";
    if (stop) return;
    const { value, done } = await source.next();
    if (done) { stop ??= "exhausted"; return; }
    const { id, ack } = value;
    await pace(id);
    const out = await seal(id).catch(() => ({ code: "network" }));
    if (out.code === "sealed") {
      stats.sealed++;
      stats.claims += out.rna.append.length;
      commit(id, out);
    } else if (out.code === "tautology") stats.tautology++;
    else {
      if (["unreachable", "network", "gave_up", "http_402"].includes(out.code)) appendFileSync(RETRY_FILE, id + "\n");
      const k = id.split(":")[0] + ":" + out.code;
      stats.refused[k] = (stats.refused[k] ?? 0) + 1;
    }
    ack();
  }
}
// SIGTERM drains the workers and checkpoints, so no sealed page goes uncommitted.
process.on("SIGTERM", () => (stop ??= "signal"));
const timers = [setInterval(report, 30e3), setInterval(() => push(), 120e3)];
await Promise.all(Array.from({ length: CONC }, worker));
timers.forEach(clearInterval);
while (pushing) await sleep(500);
await push(true);
report();
console.log(JSON.stringify({ stop }));
