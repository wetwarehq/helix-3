"""One campaign run, per helix campaigns/pace-frontier.md and campaigns/commit-artefact.md.

    crawl -> distil -> post -> research -> invent -> gate -> transcribe -> pace

The run state goes under campaigns/<id>/ in this repository (helix-3), not in helix.
Model calls go through OpenRouter; every other step is deterministic. Nothing a model
writes is put into a claim: models only propose names and quote sentences, and every
claim is built from authority records and pinned papers.

    OPENROUTER_API_KEY=... HELIX_EDITOR_SEED=... HELIX_READER_SEED=... \
      python3 runner/campaign.py campaigns/<id>/campaign.json [--budget USD] [--post]
"""

import argparse
import hashlib
import html
import json
import os
import random
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
import urllib.request
from pathlib import Path

EPMC = "https://www.ebi.ac.uk/europepmc/webservices/rest"
RANK = ["unread", "metadata-only", "abstract-read", "fulltext-claim-checked", "second-read", "human-oracle"]
DISTIL_MODEL = "google/gemini-3.5-flash"
# Corroboration reads: one per model family, so two reads are independent rather than one
# temperature-0 answer repeated. The manifest's gate.readers overrides this.
READERS = ["anthropic/claude-sonnet-5.5", "openai/gpt-5.1"]
HERE = Path(__file__).resolve().parent
# Shared by every campaign on this machine, so parallel frontiers never distil a paper twice.
CACHE = Path(os.environ.get("HELIX_CACHE", HERE.parent.parent / "swarm-cache"))
DISTIL_PAIRS = 12
SCRIBE_SALT = b"helix-3/scribe/1"
# baseline partners: a decoy claim must be judged unstated for the candidate to count
MAX_APPEND = 32
DECOYS = ["insulin", "glucagon", "cholesterol", "ATP", "dopamine", "histamine", "leptin", "serotonin", "thrombin", "glucose"]


def get(url, accept="application/json", tries=3):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"Accept": accept, "User-Agent": "helix-3-campaign/1"})
            with urllib.request.urlopen(req, timeout=60) as r:
                body = r.read().decode("utf-8", "replace")
                return json.loads(body) if accept == "application/json" else body
        except urllib.error.HTTPError as e:
            if e.code in (400, 404, 410):
                return None
            time.sleep(2 * (i + 1))
        except Exception:
            time.sleep(2 * (i + 1))
    return None


def probe(url):
    """("ok", body) | ("absent", None) | ("unavailable", None), as the endpoint's retraction gate reads it."""
    for i in range(3):
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "helix-3-campaign/1"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return "ok", json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (404, 410):
                return "absent", None
            time.sleep(2 * (i + 1))
        except Exception:
            time.sleep(2 * (i + 1))
    return "unavailable", None


WITHDRAWN = {"Retracted Publication", "Preprint-withdrawal", "Preprint-removal"}
DOI = re.compile(r"^10\.[0-9]{4,9}/[-._;()/:A-Za-z0-9]+$")


def retraction(pmid):
    """The three-source retraction gate of helix endpoint/src/lib/pins.ts for a pmid:
    Europe PMC pubType, then OpenAlex is_retracted, then Crossref updated-by. clear | retracted | unavailable."""
    state, e = probe(f"{EPMC}/search?query=EXT_ID:{pmid}%20AND%20SRC:MED&format=json&resultType=core")
    rows = ((e or {}).get("resultList") or {}).get("result") or []
    if state != "ok" or not rows:
        return "unavailable"
    r = rows[0]
    types = (r.get("pubTypeList") or {}).get("pubType") or []
    if WITHDRAWN & set([types] if isinstance(types, str) else types):
        return "retracted"
    state, oa = probe(f"https://api.openalex.org/works/pmid:{pmid}")
    if state == "unavailable":
        return "unavailable"
    if state == "ok" and oa.get("is_retracted") is True:
        return "retracted"
    doi = r.get("doi")
    if not isinstance(doi, str):
        return "clear"
    if not DOI.match(doi):
        return "unavailable"
    state, cr = probe("https://api.crossref.org/works/" + urllib.parse.quote(doi, safe=""))
    if state == "unavailable":
        return "unavailable"
    if state == "ok" and any(u.get("type") == "retraction" for u in (cr.get("message") or {}).get("updated-by") or []):
        return "retracted"
    return "clear"


def scribe(master_b64, campaign_id):
    """pace-frontier.md §Fleet: the campaign's Ed25519 scribe, HKDF-SHA256(master seed, campaign id),
    as runner/transcribe.mjs derives it from HELIX_SCRIBE_ID. Returns the base64url public key."""
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    import base64
    master = base64.urlsafe_b64decode(master_b64 + "=" * (-len(master_b64) % 4))
    seed = HKDF(algorithm=hashes.SHA256(), length=32, salt=SCRIBE_SALT, info=campaign_id.encode()).derive(master)
    pub = Ed25519PrivateKey.from_private_bytes(seed).public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return base64.urlsafe_b64encode(pub).decode().rstrip("=")


TEMPLATE = HERE / "template.json"


def pmid_key(pm):
    """The idempotency key for a pmid: page post, already inside transcribe.mjs's KEY_RE
    (16-64 chars) so it is not re-hashed and trace, rna/ and receipts/ all name the same key."""
    return "pmid-" + str(pm).zfill(11)


def pinned(repo, sha, want=None):
    """Whether `repo` was read at `sha`: it must be the commit runner/template.json pins for
    `repo` (`want`), then a local checkout under HELIX_PINS_DIR must be at it, otherwise GitHub
    must know the commit. Anything unconfirmed is a reason, never a pass."""
    if not re.fullmatch(r"[0-9a-f]{40}", sha or ""):
        return f"{sha!r} is not a commit"
    if want is None:
        return "not pinned in runner/template.json"
    if sha != want:
        return f"pinned at {sha[:12]}, runner/template.json pins {want[:12]}"
    pins_dir = os.environ.get("HELIX_PINS_DIR")
    local = Path(pins_dir) / repo.split("/")[-1] if pins_dir else None
    if local and (local / ".git").exists():
        head = subprocess.run(["git", "-C", str(local), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        return None if head == sha else f"checkout {local} is at {head[:12]}, not {sha[:12]}"
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not token:
        r = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True) if shutil.which("gh") else None
        token = r.stdout.strip() if r and r.returncode == 0 else None
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "helix-3-campaign/1"}
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        req = urllib.request.Request(f"https://api.github.com/repos/{repo}/commits/{sha}", headers=headers)
        with urllib.request.urlopen(req, timeout=30) as r:
            return None if json.loads(r.read()).get("sha") == sha else "commit mismatch"
    except urllib.error.HTTPError as e:
        return f"GitHub answered {e.code} for {sha[:12]}"
    except Exception as e:
        return f"unverifiable ({type(e).__name__})"


def cid(claim):
    """helix model.ts cid(): sha256 over the JCS of the claim without its attestations."""
    core = {k: v for k, v in claim.items() if k != "attest"}
    return "cid:" + hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


class Run:
    def __init__(self, manifest_path, budget):
        self.manifest_path = Path(manifest_path)
        self.m = json.loads(self.manifest_path.read_text())
        self.dir = self.manifest_path.parent
        self.budget = budget
        self.spent = 0.0
        self.calls = 0
        self.lock = threading.Lock()
        for d in ("lanes/crawl", "lanes/sense", "lanes/refute", "rna", "receipts", "pages"):
            (self.dir / d).mkdir(parents=True, exist_ok=True)
        self.readers = self.m["gate"].get("readers") or READERS
        if len({r.split("/")[0] for r in self.readers}) < 2:
            raise SystemExit("ungated: gate.readers must name at least two model families")

    def preflight(self, post):
        """pace-frontier.md: every pin is the commit it names (C5, stale_pin), the scribe is this
        campaign's own key, and the exemplar passes the retraction gate and its page is created
        or read before any lane starts."""
        want = json.loads(TEMPLATE.read_text()).get("pins", {})
        for repo, sha in sorted(self.m.get("pins", {}).items()):
            why = pinned(repo, sha, want.get(repo))
            if why:
                self.log("crawl", "refuse", code="stale_pin", repo=repo, pin=sha, why=why)
                raise SystemExit(f"stale_pin: {repo} {why}")
        if os.environ.get("HELIX_EDITOR_SEED"):
            want = scribe(os.environ["HELIX_EDITOR_SEED"], self.m["id"])
            if self.m.get("scribe") != want:
                raise SystemExit(f"bad_scribe: campaign.json scribe is not {want}, this campaign's key")
        ex = self.m["frontier"]["exemplar"]
        pm = ex.split(":", 1)[1]
        verdict = retraction(pm)
        self.log("crawl", "gate", paper=ex, verdict=verdict)
        if verdict != "clear":
            raise SystemExit(f"{verdict}: exemplar {ex} did not pass the retraction gate")
        if self.page(ex):
            return
        if not post:
            self.log("crawl", "skip", paper=ex, why="exemplar page absent; created only with --post")
            return
        res = self.post(ex, [{"predicate": "label", "object": "auto", "strand": "template", "pin": "auto",
                              "read": self.m["gate"]["read"]}], pmid_key(pm))
        if not res or res["status"] not in (200, 204):
            raise SystemExit(f"off_frontier: exemplar page {ex} could not be created")

    def log(self, lane, kind, **row):
        row = {"t": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "kind": kind, **row}
        with self.lock, open(self.dir / "lanes" / lane / "trace.jsonl", "a") as f:
            f.write(json.dumps(row, sort_keys=True) + "\n")

    # ---- the one non-deterministic step -------------------------------------------
    def think(self, model, system, user, max_tokens=4000):
        if self.spent >= self.budget:
            raise RuntimeError("budget")
        body = {
            "model": model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "response_format": {"type": "json_object"},
            "max_tokens": max_tokens,
            "temperature": 0,
            "usage": {"include": True},
        }
        req = urllib.request.Request(
            "https://openrouter.ai/api/v1/chat/completions",
            data=json.dumps(body).encode(),
            headers={"Authorization": "Bearer " + os.environ["OPENROUTER_API_KEY"], "Content-Type": "application/json"},
        )
        for i in range(3):
            try:
                with urllib.request.urlopen(req, timeout=300) as r:
                    d = json.loads(r.read())
                break
            except Exception as e:
                if i == 2:
                    raise
                time.sleep(5 * (i + 1))
        with self.lock:
            self.calls += 1
            self.spent += float((d.get("usage") or {}).get("cost") or 0)
        text = d["choices"][0]["message"]["content"] or "{}"
        text = re.sub(r"^```(json)?|```$", "", text.strip()).strip()
        for t in [text] + re.findall(r"\{[^{}]*\}", text)[::-1]:
            try:
                return json.loads(t)
            except json.JSONDecodeError:
                pass
        return {}

    # ---- crawl --------------------------------------------------------------------
    def crawl(self, limit, query=None):
        ex = self.m["frontier"]["exemplar"].split(":")[1]
        pmids = [ex]
        extra = []
        if query:
            d = get(f"{EPMC}/search?query={urllib.parse.quote(query)}&format=json&pageSize=1000&resultType=idlist") or {}
            extra = [x["pmid"] for x in d.get("resultList", {}).get("result", []) if x.get("pmid")]
        pmids += extra
        for kind, a, b in (("references", "referenceList", "reference"), ("citations", "citationList", "citation")):
            d = get(f"{EPMC}/MED/{ex}/{kind}?format=json&pageSize=1000") or {}
            pmids += [x["id"] for x in d.get(a, {}).get(b, []) if x.get("source") == "MED"]
        papers, seen_doi, seen = [], set(), set()
        order = list(dict.fromkeys(pmids))
        core = {}
        for i in range(0, len(order), 50):
            chunk = order[i:i + 50]
            q = urllib.parse.quote("(" + " OR ".join("EXT_ID:" + x for x in chunk) + ") AND SRC:MED")
            d = get(f"{EPMC}/search?query={q}&format=json&resultType=core&pageSize=100") or {}
            for r in d.get("resultList", {}).get("result", []):
                core[r.get("pmid")] = r
            if sum(1 for x in order[:i + 50] if (core.get(x) or {}).get("pmcid")) >= limit * 2:
                break
        for p in pmids:
            if p in seen:
                self.log("crawl", "refuse", code="duplicate_doi", pmid=p)
                continue
            seen.add(p)
            r = core.get(p)
            if not r:
                if p == ex:
                    raise SystemExit("off_frontier: exemplar does not resolve")
                continue
            doi = (r.get("doi") or "").lower()
            if doi and doi in seen_doi:
                self.log("crawl", "refuse", code="duplicate_doi", pmid=p, doi=doi)
                continue
            seen_doi.add(doi)
            types = (r.get("pubTypeList") or {}).get("pubType") or []
            if r.get("isOpenAccess") != "Y" or not r.get("pmcid") or "Retracted Publication" in types:
                self.log("crawl", "skip", pmid=p, open=r.get("isOpenAccess"), pmcid=r.get("pmcid"))
                continue
            papers.append({"pmid": p, "pmcid": r["pmcid"], "doi": doi, "title": r.get("title"), "year": r.get("pubYear")})
            self.log("crawl", "paper", pmid=p, pmcid=r["pmcid"], doi=doi)
            if len(papers) >= limit:
                break
        return papers

    # ---- distil -------------------------------------------------------------------
    @staticmethod
    def fulltext(pmcid):
        xml = get(f"{EPMC}/{pmcid}/fullTextXML", accept="application/xml")
        if not xml:
            return None
        xml = re.sub(r"<(ref-list|table-wrap|fig|supplementary-material)[\s\S]*?</\1>", " ", xml)
        text = html.unescape(re.sub(r"<[^>]+>", " ", xml))
        return re.sub(r"\s+", " ", text).strip()

    DISTIL = (
        "You read one open-access paper. List direct physical binding interactions that the paper itself states "
        "(not hypotheses, not cited background), where one partner is a human protein, "
        "and pairs the paper itself tested and found not to bind. "
        "Return JSON {{\"pairs\": [{{\"receptor_gene\": HGNC symbol, \"partner_kind\": \"protein\"|\"chemical\", "
        "\"partner\": HGNC symbol for proteins or the exact chemical name, \"stance\": \"binds\"|\"no-binding\", "
        "\"sentence\": one sentence copied verbatim from the text that states the finding}}]}}. At most {n} pairs. "
        "Copy sentences character for character. If none, return {{\"pairs\": []}}."
    )

    def frontier_terms(self):
        f = self.m["frontier"]
        return f.get("locationTerm", f["compartment"]), f.get("keyword")

    CUES = re.compile(r"\b(binds? to|binding to|bound to|interacts? with|in complex with|complexed with|"
                      r"did not bind|does not bind|no binding|failed to bind)\b", re.I)

    def distil(self, paper, text, n):
        """The pairs a paper states, frontier-blind: the frontier is applied after, by the
        authority records, so one read serves every campaign. The campaign keeps its own copy."""
        local = self.dir / "lanes" / "sense" / "distil" / f"{paper['pmid']}.json"
        if local.exists():
            return json.loads(local.read_text())[:n]
        pairs = self.shared_distil(paper, text)
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_text(json.dumps(pairs, indent=2))
        return pairs[:n]

    def shared_distil(self, paper, text):
        pmid = paper["pmid"]
        path = CACHE / "distil" / pmid[-2:] / f"{pmid}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        lock = path.with_suffix(".lock")
        while True:
            if path.exists():
                self.log("sense", "cached", pmid=pmid)
                return json.loads(path.read_text())
            try:
                fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                try:
                    if time.time() - lock.stat().st_mtime > 900:
                        lock.unlink(missing_ok=True)
                except FileNotFoundError:
                    pass
                time.sleep(2)
                continue
            try:
                if path.exists():
                    continue
                if not self.CUES.search(text):
                    pairs = []
                    self.log("sense", "skip", pmid=pmid, why="no binding sentence")
                else:
                    out = self.think(DISTIL_MODEL, self.DISTIL.format(n=DISTIL_PAIRS), text[:60000], max_tokens=12000)
                    pairs = (out.get("pairs") or [])[:DISTIL_PAIRS]
                    self.log("sense", "distil", pmid=pmid, n=len(pairs), model=DISTIL_MODEL)
                tmp = path.with_suffix(f".{os.getpid()}.tmp")
                tmp.write_text(json.dumps(pairs, indent=2))
                os.replace(tmp, path)
                return pairs
            finally:
                os.close(fd)
                lock.unlink(missing_ok=True)

    # ---- resolve (deterministic) --------------------------------------------------
    def uniprot(self, gene):
        if not re.fullmatch(r"[A-Za-z0-9-]{1,20}", gene or ""):
            return None
        q = urllib.parse.quote(f"(gene_exact:{gene}) AND (organism_id:9606) AND (reviewed:true)")
        d = get(f"https://rest.uniprot.org/uniprotkb/search?query={q}&fields=accession,gene_names,keyword,cc_subcellular_location,protein_name&size=1")
        r = ((d or {}).get("results") or [None])[0]
        if not r:
            return None
        kws = {k.get("name") for k in r.get("keywords", [])}
        locs = json.dumps([c for c in r.get("comments", []) if c.get("commentType") == "SUBCELLULAR LOCATION"]).lower()
        term, keyword = self.frontier_terms()
        return {"id": "uniprot:" + r["primaryAccession"],
                "keyword": keyword is None or keyword in kws,
                "located": term.lower() in locs}

    @staticmethod
    def chebi(name):
        d = get("https://www.ebi.ac.uk/chebi/backend/api/public/es_search/?size=5&term=" + urllib.parse.quote(name or ""))
        for h in (d or {}).get("results", []):
            s = h["_source"]
            if s.get("stars") == 3 and (s.get("name") or "").lower() == name.lower():
                return {"id": "chebi:" + s["chebi_accession"].split(":")[1]}
        return None

    # ---- research: corroborate, one read per model family ---------------------------
    READ = (
        "You are a reader. Given a passage from a paper and a claim, answer whether the passage itself "
        "states the claim as a finding of the paper (direct physical binding between the two named molecules). "
        "Reply with only the JSON object {\"stated\": true} or {\"stated\": false}, no other text."
    )
    READ_NEG = (
        "You are a reader. Given a passage from a paper and a claim, answer whether the passage itself "
        "states the claim as a finding of the paper: the two named molecules were tested and do not directly "
        "bind (a negative result, not an absence of evidence). "
        "Reply with only the JSON object {\"stated\": true} or {\"stated\": false}, no other text."
    )

    def read(self, model, passage, receptor, partner, stance="binds"):
        neg = stance == "no-binding"
        claim = f"{receptor} does not bind {partner}." if neg else f"{receptor} binds {partner}."
        out = self.think(model, self.READ_NEG if neg else self.READ, f"Passage:\n{passage}\n\nClaim: {claim}", max_tokens=1000)
        return out.get("stated") is True

    def corroborate(self, cand, decoy, passage):
        """Every reader states the candidate and none states the decoy. Reads stop at the first
        that already decides the verdict, so a refuted candidate costs one call."""
        stance = cand.get("stance") or "binds"
        c, b = {}, {}
        for model in self.readers:
            c[model] = self.read(model, passage, cand["receptor_gene"], cand["partner"], stance)
            if not c[model]:
                break
        if len(c) == len(self.readers) and all(c.values()):
            for model in self.readers:
                b[model] = self.read(model, passage, cand["receptor_gene"], decoy, stance)
                if b[model]:
                    break
        n = len(self.readers)
        metric = sum(c.values()) / n - sum(b.values()) / n
        ok = len(c) == n and all(c.values()) and len(b) == n and not any(b.values()) and metric >= self.m["gate"]["deltaMin"]
        return ok, {"candidate": c, "baseline": b, "decoy": decoy, "metric": metric, "stance": stance}

    # ---- the wiki -----------------------------------------------------------------
    def page(self, pid):
        d = get(f"{self.m['endpoint']}/wiki/{pid}")
        return d

    @staticmethod
    def has(page, predicate, obj):
        return any(c.get("predicate") == predicate and c.get("object") == obj for c in (page or {}).get("claims", []))

    @staticmethod
    def from_paper(claim, pmid):
        return f"EXT_ID:{pmid}%20" in ((claim.get("pin") or {}).get("url") or "")

    @staticmethod
    def claim(page, predicate, obj):
        return next((c for c in (page or {}).get("claims", []) if c.get("predicate") == predicate and c.get("object") == obj), None)

    def post(self, pid, claims, key):
        cpath = self.dir / "rna" / f"{key}.claims.json"
        cpath.write_text(json.dumps(claims, indent=2))
        out = self.dir / "rna" / f"{key}.json"
        env = {**os.environ, "HELIX_OUT": str(out), "HELIX_KEY": key, "HELIX_SCRIBE_ID": self.m["id"]}
        r = subprocess.run(
            ["node", str(HERE / "transcribe.mjs"), self.m["endpoint"], pid, str(cpath)],
            env=env, capture_output=True, text=True, timeout=300,
        )
        if not out.exists():
            self.log("refute", "post_error", page=pid, stderr=r.stderr[-800:])
            return None
        res = json.loads(out.read_text())
        cpath.unlink()
        if res["status"] == 200:
            (self.dir / "receipts" / f"{res['rna']['key']}.json").write_text(
                json.dumps({"page": pid, "root": res["root"], "receipt": res["receipt"], "append": res["rna"]["append"]}, indent=2)
            )
        return res


def post_page(run, pid, cs, gate_read):
    """One page's corroborated claims (plus label/length on a new page and its cites) as
    sequential RNAs of at most MAX_APPEND claims; the claims that sealed."""
    sealed = []
    page = run.page(pid)
    claims = []
    if not page:
        claims += [
            {"predicate": "label", "object": "auto", "strand": "template", "pin": "auto", "read": gate_read},
            {"predicate": "length", "object": "auto", "strand": "template", "pin": "auto", "read": gate_read},
        ]
    for c in cs:
        obj = {"id": c["object"]} if c["path"] == "binds" else {"cid": c["target"]}
        claims.append({"predicate": c["path"], "object": obj, "strand": "template",
                       "pin": "paper:" + c["pmid"], "read": gate_read, "attest": gate_read})
    for pm in sorted({c["pmid"] for c in cs}):
        if not run.has(page, "cites", {"id": "pmid:" + pm}):
            claims.append({"predicate": "cites", "object": {"id": "pmid:" + pm}, "strand": "template",
                           "pin": "paper:" + pm, "read": gate_read, "attest": gate_read})
    key = hashlib.sha256(json.dumps([pid, claims], sort_keys=True).encode()).hexdigest()[:16]
    # contract §1: at most 32 claims per RNA, so a longer artefact is sequential RNAs, in order
    chunks = [claims[i:i + MAX_APPEND] for i in range(0, len(claims), MAX_APPEND)]
    for i, chunk in enumerate(chunks):
        k = key if len(chunks) == 1 else f"{key}-{i}"
        res = run.post(pid, chunk, k)
        status = res and res["status"]
        print(f"transcribe {pid} [{i + 1}/{len(chunks)}]: {status}", flush=True)
        run.log("refute", "transcribe", page=pid, key=k, status=status,
                body=(res or {}).get("body", "")[:300] if status != 200 else None)
        if status == 200:
            sealed += res["rna"]["append"]
        elif status == 204:
            run.log("refute", "refuse", code="tautology", page=pid, key=k)
        else:
            return sealed
    return sealed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("manifest")
    ap.add_argument("--budget", type=float, default=50.0)
    ap.add_argument("--papers", type=int, default=60)
    ap.add_argument("--pairs", type=int, default=6)
    ap.add_argument("--query", help="Europe PMC query whose open papers join the exemplar's neighbourhood")
    ap.add_argument("--post", action="store_true")
    a = ap.parse_args()
    run = Run(a.manifest, a.budget)
    m = run.m
    gate_read = m["gate"]["read"]
    run.preflight(a.post)

    papers = run.crawl(a.papers, a.query)
    print(f"crawl: {len(papers)} open papers", flush=True)

    def sense(p):
        missing = CACHE / "nofulltext" / p["pmcid"]
        text = None if missing.exists() else run.fulltext(p["pmcid"])
        if not text:
            missing.parent.mkdir(parents=True, exist_ok=True)
            missing.touch()
            run.log("crawl", "skip", pmid=p["pmid"], why="no fulltext")
            return p, None, []
        try:
            return p, text, run.distil(p, text, a.pairs)
        except Exception as e:
            run.log("sense", "error", pmid=p["pmid"], why=type(e).__name__)
            return p, None, []

    with ThreadPoolExecutor(8) as pool:
        sensed = list(pool.map(sense, papers))

    cands = []
    for p, text, pairs in sensed:
        if not text:
            continue
        flat = text
        for q in pairs:
            s = re.sub(r"\s+", " ", (q.get("sentence") or "")).strip()
            idx = flat.find(s) if len(s) > 20 else -1
            if idx < 0:
                run.log("sense", "refuse", code="prose_leak", pmid=p["pmid"], why="sentence not verbatim")
                continue
            rec = run.uniprot(q.get("receptor_gene"))
            if not rec or not (rec["keyword"] and rec["located"]):
                run.log("sense", "refuse", code="off_frontier", pmid=p["pmid"], gene=q.get("receptor_gene"))
                continue
            part = run.uniprot(q.get("partner")) if q.get("partner_kind") == "protein" else run.chebi(q.get("partner"))
            if not part or part["id"] == rec["id"]:
                run.log("sense", "skip", pmid=p["pmid"], why="partner unresolved", partner=q.get("partner"))
                continue
            passage = flat[max(0, idx - 600): idx + len(s) + 600]
            cands.append({**q, "pmid": p["pmid"], "subject": rec["id"], "object": part["id"], "passage": passage})
            run.log("sense", "need", pmid=p["pmid"], subject=rec["id"], object=part["id"])
    print(f"distil: {len(cands)} candidate needs, ${run.spent:.2f}", flush=True)

    # dedupe on (subject, object, pmid)
    uniq = {}
    for c in cands:
        uniq.setdefault((c["subject"], c["object"], c["pmid"]), c)
    cands = list(uniq.values())
    partners = sorted({c["partner"] for c in cands} | set(DECOYS))
    rng = random.Random(m["id"])

    # A pair the page has no binds claim for is a new binds claim. A pair it already holds
    # becomes a supports claim on that binds claim when another paper states it, or a refutes
    # claim when a paper states the pair does not bind (commit-artefact.md, refutation path).
    # Each paper's supports/refutes is its own evidence; only the same paper twice is unneeded.
    # A pair new to the page that several papers in this batch state is one binds claim, and the
    # other papers' supports/refutes wait for it to seal (`after`), since its cid names its pin.
    released = []
    fresh = set()
    for c in sorted(cands, key=lambda c: c.get("stance") == "no-binding"):
        page = run.page(c["subject"])
        stance = c.get("stance") or "binds"
        pair = (c["subject"], c["object"])
        target = run.claim(page, "binds", {"id": c["object"]})
        if target or pair in fresh:
            path = "refutes" if stance == "no-binding" else "supports"
        else:
            path = "refutes" if stance == "no-binding" else "binds"
        if path != "binds":
            same = target and run.from_paper(target, c["pmid"])
            again = target and any(x.get("predicate") == path and x.get("object") == {"cid": cid(target)}
                                   and run.from_paper(x, c["pmid"]) for x in (page or {}).get("claims", []))
            if (not target and pair not in fresh) or (path == "supports" and same) or again:
                run.log("refute", "refuse", code="unneeded", subject=c["subject"], object=c["object"], path=path)
                continue
            if target:
                c["target"] = cid(target)
            else:
                c["after"] = True
        else:
            fresh.add(pair)
        c["path"] = path
        others = [x for x in partners if x.lower() != c["partner"].lower() and x.lower() not in c["passage"].lower()]
        if not others:
            continue
        decoy = rng.choice(others)
        prediction = {"claim": [c["subject"], path, c.get("target") or c["object"]], "pmid": c["pmid"],
                      "rule": f"every reader ({', '.join(run.readers)}) stated it, none stated the decoy, "
                              f"gap >= {m['gate']['deltaMin']}"}
        run.log("refute", "predict", **prediction)
        try:
            ok, v = run.corroborate(c, decoy, c["passage"])
        except RuntimeError:
            break
        run.log("refute", "verdict", subject=c["subject"], object=c["object"], pmid=c["pmid"],
                verdict="Corroborated" if ok else "Refuted", **v)
        if ok:
            released.append(c)
    print(f"research: {len(released)} corroborated, ${run.spent:.2f}", flush=True)

    sealed = []
    if a.post:
        by_page = {}
        for c in released:
            by_page.setdefault(c["subject"], []).append(c)
        # Papers on a pair this batch first binds wait for that binds claim to seal, then go in a
        # second RNA as supports/refutes on its cid; one whose binds did not seal is dropped.
        later = {}
        for pid in list(by_page):
            later[pid] = [c for c in by_page[pid] if c.get("after")]
            by_page[pid] = [c for c in by_page[pid] if not c.get("after")]
        for pid, cs in sorted(by_page.items()):
            sealed += post_page(run, pid, cs, gate_read)
            if not later[pid]:
                continue
            page = run.page(pid)
            ready = []
            for c in later[pid]:
                target = run.claim(page, "binds", {"id": c["object"]})
                if target and not (c["path"] == "supports" and run.from_paper(target, c["pmid"])):
                    ready.append({**c, "target": cid(target)})
                else:
                    run.log("refute", "refuse", code="unneeded", subject=c["subject"], object=c["object"], path=c["path"])
            if ready:
                sealed += post_page(run, pid, ready, gate_read)
        for pm in sorted({c["pmid"] for c in released}):
            if run.page("pmid:" + pm):
                continue
            claims = [{"predicate": "label", "object": "auto", "strand": "template", "pin": "auto", "read": gate_read}]
            res = run.post("pmid:" + pm, claims, pmid_key(pm))
            status = res and res["status"]
            print(f"transcribe pmid:{pm}: {status}", flush=True)
            if status == 200:
                sealed += res["rna"]["append"]

    gr = RANK.index(gate_read)
    paced = [c for c in sealed if c["strand"] == "template" and RANK.index(c["read"]) >= gr]
    pace = len(paced) + sum(1 for c in paced if c["predicate"] in ("supports", "refutes"))
    summary = {"papers": len(papers), "needs": len(cands), "corroborated": len(released), "sealed": len(sealed),
               "supports": sum(1 for c in sealed if c["predicate"] == "supports"),
               "refutes": sum(1 for c in sealed if c["predicate"] == "refutes"),
               "pace": pace, "spentUSD": round(run.spent, 4), "modelCalls": run.calls,
               "models": {"distil": DISTIL_MODEL, "read": run.readers}}
    pace_path = run.dir / "pace.json"
    turns = json.loads(pace_path.read_text())["turns"] if pace_path.exists() else []
    summary = {"turn": len(turns) + 1, **summary}
    total = {k: sum(t[k] for t in turns + [summary]) for k in ("sealed", "pace", "spentUSD", "modelCalls")}
    pace_path.write_text(json.dumps({"turns": turns + [summary], "total": total}, indent=2) + "\n")
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
