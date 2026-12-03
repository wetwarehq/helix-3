// An editor client for skills/transcribe-page.md. It reads the 402 offer, builds one
// RNA from claims given as JSON, signs it with an Ed25519 seed and posts it.
//
//   HELIX_EDITOR_SEED=<b64url seed> node scripts/transcribe.mjs <base url> <page id> <claims.json>
//
// For a template claim with "pin": "auto", the pin is filled from the pin table: the
// pinned value is fetched and hashed (docs/pin-references.md).
//
// Copied from helix endpoint/scripts/transcribe.mjs for campaign runs, with:
//   retries and tautology drops (see below), so parallel lanes can post to the same page
//   "pin": "paper:<pmid>"   a paper-row pin (Europe PMC, /resultList/result/0/pmid)
//   "attest": "<read>"      a reader attestation signed with HELIX_READER_SEED
//   HELIX_OUT=<file>        writes { rna, status, root, receipt, body } as JSON
//   HELIX_KEY=<key>         the caller's idempotency key, kept across every retry of this RNA
//   HELIX_SCRIBE_ID=<id>    sign as the campaign's own scribe, derived from HELIX_EDITOR_SEED
import { createHash, createPrivateKey, createPublicKey, hkdfSync, randomUUID, sign } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";

const [base, id, claimsPath] = process.argv.slice(2);
if (!base || !id || !claimsPath) {
  console.error("usage: node scripts/transcribe.mjs <base url> <page id> <claims.json>");
  process.exit(2);
}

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
// pace-frontier.md §Fleet: one Ed25519 editor key per campaign, HKDF(master seed, campaign id)
const SCRIBE_ID = process.env.HELIX_SCRIBE_ID;
const seed = SCRIBE_ID ? Buffer.from(hkdfSync("sha256", master, "helix-3/scribe/1", SCRIBE_ID, 32)) : master;
const keyOf = (seed) =>
  createPrivateKey({
    key: Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), seed]),
    format: "der",
    type: "pkcs8",
  });
const pubOf = (k) => createPublicKey(k).export({ format: "der", type: "spki" }).subarray(-32).toString("base64url");
const sk = keyOf(seed);
const editor = pubOf(sk);
const signObj = (x, k = sk) => sign(null, sha(jcs(x)), k).toString("base64url");

const PIN = {
  "hgnc:label": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/name"],
  "hgnc:located-at": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/location"],
  "hgnc:same-as": ["https://rest.genenames.org/fetch/hgnc_id/{ref}", "/response/docs/0/ensembl_gene_id"],
  "ensembl:label": ["https://rest.ensembl.org/lookup/id/{ref}?content-type=application/json", "/display_name"],
  "ensembl:transcribed-to": ["https://rest.ensembl.org/lookup/id/{ref}?content-type=application/json", "/canonical_transcript"],
  "ensembl:translated-to": [
    "https://rest.ensembl.org/xrefs/id/{ref}?external_db=Uniprot/SWISSPROT;all_levels=1;content-type=application/json",
    "/0/primary_id",
  ],
  "uniprot:label": ["https://rest.uniprot.org/uniprotkb/{ref}.json", "/proteinDescription/recommendedName/fullName/value"],
  "uniprot:length": ["https://rest.uniprot.org/uniprotkb/{ref}.json", "/sequence/length"],
  "pdb:label": ["https://data.rcsb.org/rest/v1/core/entry/{ref}", "/struct/title"],
  "chebi:label": ["https://www.ebi.ac.uk/chebi/backend/api/public/compound/{ref}/", "/name"],
  "pmid:label": [
    "https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=EXT_ID:{ref}%20AND%20SRC:MED&format=json&resultType=core",
    "/resultList/result/0/title",
  ],
};

const pointer = (doc, path) =>
  path.split("/").slice(1).reduce((cur, p) => (cur == null ? undefined : cur[p.replace(/~1/g, "/").replace(/~0/g, "~")]), doc);

// The authority's own version of the record (as in runner/type1.mjs), so a pin says which release it read.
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

async function autoPin(claim) {
  const [ns, ref] = claim.subject.split(/:(.*)/s);
  const row = PIN[ns + ":" + claim.predicate];
  if (!row) throw new Error("no pin-table row for " + ns + ":" + claim.predicate);
  const url = row[0].replace("{ref}", ref);
  const res = await fetch(url, { headers: { Accept: "application/json" }, redirect: "manual" });
  if (res.status !== 200) throw new Error(`${url}: ${res.status}`);
  const doc = await res.json();
  const value = pointer(doc, row[1]);
  if (value === undefined) throw new Error(`${url}: ${row[1]} missing`);
  return {
    pin: {
      source: ns,
      release: claim.release ?? releaseOf(ns, doc),
      url,
      field: row[1],
      digest: "sha256:" + sha(jcs(value)).toString("hex"),
    },
    value,
  };
}

const EUROPEPMC = (pmid) =>
  `https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=EXT_ID:${pmid}%20AND%20SRC:MED&format=json&resultType=core`;

async function paperPin(pmid) {
  const url = EUROPEPMC(pmid);
  const field = "/resultList/result/0/pmid";
  const res = await fetch(url, { headers: { Accept: "application/json" }, redirect: "manual" });
  if (res.status !== 200) throw new Error(`${url}: ${res.status}`);
  const doc = await res.json();
  const value = pointer(doc, field);
  if (String(value) !== pmid) throw new Error(`${url}: pmid ${value} != ${pmid}`);
  return { source: "pmid", release: releaseOf("pmid", doc), url, field, digest: "sha256:" + sha(jcs(value)).toString("hex") };
}

let reader = null;
const readerKey = () => {
  if (reader) return reader;
  const s = Buffer.from(process.env.HELIX_READER_SEED ?? "", "base64url");
  if (s.length !== 32) throw new Error("HELIX_READER_SEED must be a 32-byte base64url seed");
  const k = keyOf(s);
  return (reader = { k, pub: pubOf(k) });
};

const claims = [];
for (const c of JSON.parse(readFileSync(claimsPath, "utf8"))) {
  const claim = { ...c, subject: id };
  delete claim.release;
  delete claim.attest;
  if (c.pin === "auto") {
    const { pin, value } = await autoPin({ ...c, subject: id });
    claim.pin = pin;
    if (claim.object === "auto") claim.object = { lit: String(value) };
  } else if (typeof c.pin === "string" && c.pin.startsWith("paper:")) {
    claim.pin = await paperPin(c.pin.slice("paper:".length));
  }
  if (typeof c.attest === "string") {
    const r = readerKey();
    const core = sha(jcs(claim)).toString("hex");
    claim.attest = [{ reader: r.pub, read: c.attest, sig: signObj({ core, read: c.attest }, r.k) }];
  }
  claims.push(claim);
}

// Network tautologies are handled here, not by the caller: a claim the page already holds is
// dropped before posting (joining it again changes nothing), and a refusal that only says the
// network moved under us (stale_parent, replay, expired, unavailable, a 5xx or a failed fetch)
// takes a fresh 402 offer and is posted again with backoff.
//
// The idempotency key is the caller's (HELIX_KEY), the same on every attempt, so a post whose
// answer was lost is sent again byte for byte and the endpoint answers with the stored receipt.
// Only a refusal (an answer, not a lost one) takes a fresh offer, still under the same key.
const RETRY = new Set(["stale_parent", "replay", "expired", "unavailable"]);
const KEY_RE = /^[A-Za-z0-9_-]{16,64}$/;
const normKey = (k) => (KEY_RE.test(k) ? k : sha(String(k)).toString("hex").slice(0, 32));
let key = normKey(process.env.HELIX_KEY || randomUUID().replace(/-/g, ""));
const TRIES = Number(process.env.HELIX_TRIES ?? 5);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// supports/refutes from different papers are independent evidence for one claim, so their
// tautology key carries the paper; any other claim is a tautology on (predicate, object).
const keyOfClaim = (c) =>
  jcs(c.predicate === "supports" || c.predicate === "refutes" ? [c.predicate, c.object, c.pin?.url ?? null] : [c.predicate, c.object]);

async function current() {
  const r = await fetch(`${base}/wiki/${id}`, { headers: { Accept: "application/json" } });
  return r.status === 200 ? r.json() : null;
}

let rna = null;
let res = null;
let body = "";
let pr = null;
let tautologies = 0;
let pending = claims;
// The last post whose answer never arrived: sent again unchanged while its offer is live.
let unanswered = null;
for (let attempt = 1; attempt <= TRIES; attempt++) {
  try {
    let header;
    if (unanswered && Date.parse(unanswered.rna.expires) > Date.now()) {
      ({ rna, header } = unanswered);
    } else {
      unanswered = null;
      const page = await current();
      if (page) {
        // A tautology is an equal (predicate, object); a new authority value for label or
        // length is an update, which the page renders as the current one.
        const have = new Set((page.claims ?? []).map(keyOfClaim));
        const kept = pending.filter((c) => !have.has(keyOfClaim(c)));
        tautologies += pending.length - kept.length;
        pending = kept;
      }
      if (!pending.length) {
        res = { status: 204 };
        body = JSON.stringify({ code: "tautology", id });
        break;
      }
      const first = await fetch(`${base}/wiki/${id}`, { method: "POST" });
      if (first.status !== 402) throw new Error(`expected 402, got ${first.status}: ${await first.text()}`);
      const offer = JSON.parse(Buffer.from(first.headers.get("PAYMENT-REQUIRED"), "base64").toString("utf8"));
      const info = offer.extensions["helix-page"].info;
      rna = { id: info.id, editor, parent: info.parent, append: pending, key, nonce: info.nonce, expires: info.expires };
      const payload = {
        x402Version: 2,
        resource: offer.resource,
        accepted: offer.accepts[0],
        payload: { rna, sig: signObj(rna) },
        extensions: {
          "helix-page": { info: { ...info, key: rna.key } },
          "payment-identifier": { info: { required: true, id: rna.key } },
        },
      };
      header = Buffer.from(JSON.stringify(payload)).toString("base64");
    }
    unanswered = { rna, header };
    res = await fetch(`${base}/wiki/${id}`, { method: "POST", headers: { "PAYMENT-SIGNATURE": header } });
    unanswered = null;
    const prh = res.headers.get("PAYMENT-RESPONSE");
    pr = prh ? JSON.parse(Buffer.from(prh, "base64").toString("utf8")) : null;
    body = await res.text();
    console.log("attempt", attempt, "status", res.status, "Helix-Root", res.headers.get("Helix-Root"));
    if (res.status === 200) break;
    let code = null;
    try { code = JSON.parse(body).code; } catch {}
    if (code === "duplicate") continue;
    // The key already settled a different RNA (an earlier run of this artefact): what it
    // sealed drops out as tautologies, and anything left goes under a key derived from it.
    if (code === "replay") {
      key = normKey(sha(key + "/replay").toString("hex").slice(0, 32));
      continue;
    }
    if (!RETRY.has(code) && res.status < 500) break;
  } catch (e) {
    console.log("attempt", attempt, "error", String(e).slice(0, 300));
    if (attempt === TRIES) throw e;
  }
  await sleep(2000 * attempt + Math.floor(Math.random() * 1500));
}
console.log(body);
if (process.env.HELIX_OUT) {
  writeFileSync(
    process.env.HELIX_OUT,
    JSON.stringify(
      {
        rna,
        status: res?.status ?? null,
        root: res?.headers?.get?.("Helix-Root") ?? null,
        receipt: pr,
        tautologies,
        body,
      },
      null,
      2,
    ),
  );
}
