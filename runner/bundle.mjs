// Type I receipts as content-addressed bundles under a Merkle manifest (issue #5).
//
// A bundle is up to SHARD receipts, one JCS line each, compressed with zstd. It is named by the
// sha256 of its uncompressed lines, so the name survives a different zstd build; the manifest
// also records the compressed file's sha256. Each receipt is a Merkle leaf, each bundle a root,
// and type1/manifest.json holds the root over every bundle in order:
//
//   leaf = sha256(0x00 || line)      node = sha256(0x01 || left || right)      (RFC 6962 §2.1)
//
// `bundles` are sealed at SHARD receipts; `open` are the small bundles each checkpoint adds,
// folded into sealed ones once they hold SHARD between them. Both are verified the same way.
//
//   node runner/bundle.mjs pack --git-dir <repo> --rev <rev> --out <dir>
//       pack every type1/<ns>/<shard>/<ref>.json receipt at <rev> into <dir>/type1/
//   node runner/bundle.mjs verify [--git-dir <repo>] [--rev HEAD] [--root <dir>] [--legacy <rev>]
//       check every bundle against the manifest and every receipt's step hash, reading the
//       manifest from <rev> and the bundles from the ref it names (fetch it first:
//       git fetch origin refs/type1/receipts:refs/type1/receipts), or both from <dir>;
//       with --legacy, also that every per-file receipt at <rev> is bundled, unchanged and in order
import { createHash } from "node:crypto";
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { constants, zstdCompressSync, zstdDecompressSync } from "node:zlib";

export const SHARD = Number(process.env.TYPE1_SHARD ?? 10000);
const LEVEL = 19;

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

const sha = (...parts) => {
  const h = createHash("sha256");
  for (const p of parts) h.update(p);
  return h.digest();
};

// web contract §19, as runner/type1.mjs commits it
const raw32 = (h) => (/^[0-9a-f]{64}$/.test(h ?? "") ? Buffer.from(h, "hex") : sha(String(h ?? "")));
export const stepId = (r) =>
  sha(Buffer.from("step1"), sha(jcs(r.rna)), raw32(r.rna.parent), raw32(r.root)).toString("hex");

export const leaf = (line) => sha(Buffer.from([0]), Buffer.from(line));
export function merkle(hashes) {
  if (!hashes.length) return sha(Buffer.alloc(0));
  if (hashes.length === 1) return hashes[0];
  let k = 1;
  while (k * 2 < hashes.length) k *= 2;
  return sha(Buffer.from([1]), merkle(hashes.slice(0, k)), merkle(hashes.slice(k)));
}

/** One bundle from receipts, in the order given: { entry, bytes } with bytes the .jsonl.zst. */
export function pack(records, dir = "type1/bundles") {
  const lines = records.map(jcs);
  const content = Buffer.from(lines.join("\n") + "\n");
  const bytes = zstdCompressSync(content, {
    params: { [constants.ZSTD_c_compressionLevel]: LEVEL, [constants.ZSTD_c_checksumFlag]: 1 },
  });
  const name = sha(content).toString("hex");
  const entry = {
    file: `${dir}/${name}.jsonl.zst`,
    content: "sha256:" + name,
    zst: "sha256:" + sha(bytes).toString("hex"),
    count: lines.length,
    root: merkle(lines.map(leaf)).toString("hex"),
    first: records[0].page,
    last: records.at(-1).page,
  };
  return { entry, bytes };
}

export function manifestOf(bundles, open = []) {
  const all = [...bundles, ...open];
  return {
    version: 1,
    format: "jsonl.zst, one JCS receipt per line",
    leaf: "sha256(0x00 || line)",
    node: "sha256(0x01 || left || right)",
    shard: SHARD,
    count: all.reduce((n, b) => n + b.count, 0),
    root: merkle(all.map((b) => Buffer.from(b.root, "hex"))).toString("hex"),
    bundles,
    open,
  };
}

/** The receipts of one bundle, after checking it against its manifest entry. */
export function unpack(entry, bytes) {
  const fail = (why) => { throw new Error(`${entry.file}: ${why}`); };
  if ("sha256:" + sha(bytes).toString("hex") !== entry.zst) fail("zst digest");
  const content = zstdDecompressSync(bytes);
  if ("sha256:" + sha(content).toString("hex") !== entry.content) fail("content digest");
  const lines = content.toString("utf8").split("\n");
  if (lines.pop() !== "") fail("no final newline");
  if (lines.length !== entry.count) fail("count");
  if (merkle(lines.map(leaf)).toString("hex") !== entry.root) fail("merkle root");
  return lines.map((line, i) => {
    const r = JSON.parse(line);
    if (jcs(r) !== line) fail(`line ${i + 1} is not JCS`);
    // receipts sealed before type1.mjs named the step carry none; it is derived the same way
    if (r.step !== undefined && r.step !== stepId(r)) fail(`line ${i + 1} (${r.page}): step hash`);
    return r;
  });
}

export function verifyManifest(m, read) {
  const all = [...m.bundles, ...m.open];
  if (m.count !== all.reduce((n, b) => n + b.count, 0)) throw new Error("manifest count");
  if (merkle(all.map((b) => Buffer.from(b.root, "hex"))).toString("hex") !== m.root) throw new Error("manifest root");
  return all.map((b) => unpack(b, read(b.file)));
}

// ---- per-file receipts at a revision, in tree order --------------------------------------
async function* treeReceipts(gitDir, rev) {
  const ls = spawn("git", ["--git-dir", gitDir, "ls-tree", "-r", "-z", rev, "--", "type1"], { stdio: ["ignore", "pipe", "inherit"] });
  const entries = [];
  let buf = "";
  for await (const d of ls.stdout) buf += d;
  for (const e of buf.split("\0").filter(Boolean)) {
    const [meta, path] = e.split("\t");
    if (/^type1\/[^/]+\/[^/]+\/[^/]+\.json$/.test(path)) entries.push({ oid: meta.split(" ")[2], path });
  }
  const cat = spawn("git", ["--git-dir", gitDir, "cat-file", "--batch"], { stdio: ["pipe", "pipe", "inherit"] });
  const feed = (async () => {
    for (const e of entries) if (!cat.stdin.write(e.oid + "\n")) await new Promise((r) => cat.stdin.once("drain", r));
    cat.stdin.end();
  })();
  let pending = Buffer.alloc(0);
  let i = 0;
  for await (const chunk of cat.stdout) {
    pending = Buffer.concat([pending, chunk]);
    for (;;) {
      const nl = pending.indexOf(10);
      if (nl < 0) break;
      const size = Number(pending.subarray(0, nl).toString().split(" ")[2]);
      if (pending.length < nl + 1 + size + 1) break;
      const body = pending.subarray(nl + 1, nl + 1 + size).toString("utf8");
      pending = pending.subarray(nl + 1 + size + 1);
      yield { path: entries[i++].path, record: JSON.parse(body) };
    }
  }
  await feed;
  if (i !== entries.length) throw new Error(`read ${i} of ${entries.length} receipts`);
}

async function packTree(gitDir, rev, out) {
  const bundles = [];
  let batch = [], ns = null;
  const flush = () => {
    if (!batch.length) return;
    const { entry, bytes } = pack(batch);
    mkdirSync(dirname(join(out, entry.file)), { recursive: true });
    writeFileSync(join(out, entry.file), bytes);
    bundles.push(entry);
    console.error(`${entry.file} ${entry.count} ${entry.first}..${entry.last}`);
    batch = [];
  };
  for await (const { path, record } of treeReceipts(gitDir, rev)) {
    const n = path.split("/")[1];
    if (n !== ns || batch.length === SHARD) { flush(); ns = n; }
    batch.push(record);
  }
  flush();
  const m = { ref: "refs/type1/receipts", ...manifestOf(bundles) };
  writeFileSync(join(out, "type1", "manifest.json"), JSON.stringify(m, null, 2) + "\n");
  return m;
}

const show = (gitDir, spec) => execFileSync("git", ["--git-dir", gitDir, "cat-file", "blob", spec], { maxBuffer: 1 << 28 });

async function verify(gitDir, rev, root, legacy) {
  const m = JSON.parse(root ? readFileSync(join(root, "type1", "manifest.json"), "utf8") : show(gitDir, `${rev}:type1/manifest.json`));
  const records = verifyManifest(m, (f) => (root ? readFileSync(join(root, f)) : show(gitDir, `${m.ref ?? "refs/type1/receipts"}:${f}`))).flat();
  console.error(`manifest ok: ${m.bundles.length + m.open.length} bundles, ${m.count} receipts, root ${m.root}`);
  if (legacy) {
    let i = 0;
    for await (const { path, record } of treeReceipts(gitDir, legacy)) {
      if (jcs(records[i]) !== jcs(record)) throw new Error(`${path}: differs from bundled receipt ${i}`);
      i++;
    }
    if (i !== records.length) throw new Error(`${legacy} has ${i} receipts, the bundles ${records.length}`);
    console.error(`every receipt at ${legacy} is bundled unchanged: ${i}`);
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const arg = (k, d) => {
    const i = process.argv.indexOf("--" + k);
    return i > 0 ? process.argv[i + 1] : d;
  };
  const cmd = process.argv[2];
  if (cmd === "pack") await packTree(arg("git-dir", ".git"), arg("rev", "HEAD"), arg("out", "."));
  else if (cmd === "verify") await verify(arg("git-dir", ".git"), arg("rev", "HEAD"), arg("root"), arg("legacy"));
  else {
    console.error("usage: node runner/bundle.mjs pack|verify [...]");
    process.exit(2);
  }
}
