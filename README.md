# helix-3

The research swarm against the live helix wiki at [getwetware.xyz](https://getwetware.xyz),
now on `helix: 2` ([wetwareorg/helix#24](https://github.com/wetwareorg/helix/pull/24)), and the
artefacts it sealed. State 3 after [helix-1](https://github.com/wetwarehq/helix-1), which ran
20 frontiers one at a time.

What changed from helix-1:

| | helix-1 | helix-3 |
|---|---|---|
| Wiki | `helix: 1`, linear page roots | `helix: 2`: page roots plus the DAH (`/dah`), offers on network `helix:2` |
| Frontiers | 20 | 40: the first 20 plus GPCRs, cytokines, matrix, phosphatases, GTPases, ubiquitin, autophagy, apoptosis, mitochondrial import, splicing, chromatin, nucleolus, nuclear pore, centrosome, endosome, peroxisome, ER lipids, synapse, lipid droplets, antigen presentation |
| Turns | one at a time | `--workers` at a time (default 4); commits and pushes serialized |
| Network tautologies | a refusal ended the post | handled in `runner/transcribe.mjs`: claims the page already holds are dropped before posting (`tautology`, status 204 when nothing is left); `stale_parent`, `replay`, `expired`, `unavailable`, 5xx and failed fetches take a fresh 402 offer and retry with backoff |
| Anchor | none | each turn's commit records the DAH root, vertex and edge counts after it (`campaigns/<id>/dah.jsonl`) |

`runner/fleet.py` runs campaign turns over the frontiers (a function in a compartment). Each
turn finds its exemplar by Europe PMC query, runs `runner/campaign.py`
(crawl -> distil -> research -> gate -> transcribe -> pace) and commits what it sealed: one
commit per page, holding the settle receipt, the signed RNA and the page as the endpoint
served it, then one commit for the turn's lane traces, `pace.json` and DAH root.

The swarm stops at the first of `--commits`, `--budget` (OpenRouter USD, read from the key's
usage) and `--hours`; `--start N` resumes at cycle N.

    OPENROUTER_API_KEY=... HELIX_EDITOR_SEED=... HELIX_READER_SEED=... GITHUB_TOKEN=... \
      runner/run.sh --workers 4 --commits 2000 --budget 95 --hours 12

Gates are the ones in helix `campaigns/commit-artefact.md`: a pair is Needed (not already on
the page), Predicted (distilled with a verbatim sentence before any read), Corroborated (a
second model reads the passage `replicates` times, says stated every time and rejects a decoy
partner every time) and Pinnable (subject is a reviewed human UniProt entry at the frontier's
compartment, object a 3-star ChEBI name or UniProt entry). Model text never enters a claim:
every object is an identifier or an authority value.

Layout per campaign: `campaigns/<id>/campaign.json`, `lanes/<lane>/trace.jsonl`,
`rna/<key>.json`, `receipts/<key>.json`, `pages/<id>.json`, `pace.json`, `dah.jsonl`.

## Type I lanes

`runner/type1.mjs` is the fast system, the Type 1 half of web contract §19 (wetwareorg/web
`84fcc11`): no model, no reader, no gate. Each lane streams page ids
from one authority and posts the values the helix pin table already names, so the verifier
re-reads the same pin and either agrees or refuses:

| lane | ids from | claims |
| --- | --- | --- |
| `uniprot` | every reviewed UniProtKB entry | `label`, `length` |
| `pdb` | RCSB current holdings | `label` |
| `pmid` | Europe PMC, 2000-2026 with abstract | `label` (paced by `--pmid-rate`: the verifier asks OpenAlex about every paper) |
| `chebi` | ChEBI ids in order | `label` |
| `hgnc` | every approved HGNC gene | `label`, `located-at`, `same-as` |

Values the network's literal grammar would refuse are dropped before posting, a page already on
the wiki is a tautology and skipped, and conflicting or failed writes get a fresh offer and a
retry. Every sealed page is one commit under `type1/<ns>/<shard>/`, written through a single
`git fast-import` stream, so run it in a dedicated clone. Lane cursors are committed to
`type1/state.json` at every push, so a rerun resumes. Each commit names its step id,
`sha256("step1" || sha256(jcs(rna)) || parent || root)`, which depends only on what the step joined.

Each authority is held to about 8 requests a second (15 for RCSB). An authority that stops
answering cools down for two minutes, and the ids it held go to `../type1-retry.txt`, which the
`retry` lane takes over on the next run. helix writes stay O(1) per page; `/dah` and A2A
`dahJoin` still hash the whole graph on every call.

    HELIX_EDITOR_SEED=... node runner/type1.mjs --lanes retry,uniprot,pdb,pmid,chebi,hgnc \
      --concurrency 256 --target 1000000 --hours 12 --push origin
