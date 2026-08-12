# CryptoSkulls On-Chain Census

Counts where all 10,000 [CryptoSkulls](https://cryptoskulls.com) actually are, and how many of the wallets holding them still show signs of life.

Every number this produces comes from raw Ethereum state. No third-party APIs, no indexers, no proprietary data. Run it against any archive node and you get the same answer — that's the point.

**Contract:** [`0xc1caf0c19a8ac28c41fe59ba6c754e4b9bd54de9`](https://etherscan.io/address/0xc1caf0c19a8ac28c41fe59ba6c754e4b9bd54de9)

---

## Published results

Snapshot at block **25,732,506** (11 Aug 2026, 14:59 UTC):

| | Skulls | Share |
|---|---:|---:|
| Active wallets (sent a tx in the past year) | 3,946 | 39.5% |
| Holder smart wallets | 408 | 4.1% |
| Project multisig | 876 | 8.8% |
| Quiet ~1 year | 2,548 | 25.5% |
| Silent 3+ years | 1,594 | 15.9% |
| Silent 5+ years | 77 | 0.8% |
| Never sent a transaction | 452 | 4.5% |
| Protocols and vaults | 99 | 1.0% |
| **Burned** | **0** | **—** |

- **3,789** human holders · **2.6** skulls each on average
- **52,804** transfers over seven years · **5.3** per skull
- **2,123** skulls (21.2%) in wallets silent 3+ years or never used

To reproduce these exact figures, pass `--snapshot-block 25732506`.

---

## Quick start

```bash
git clone https://github.com/<org>/cryptoskulls-census
cd cryptoskulls-census

python3 -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install requests

export ETH_RPC_URL="https://eth-mainnet.g.alchemy.com/v2/YOUR_KEY"
python3 cryptoskulls_census.py --snapshot-block 25732506
```

Python 3.8+. One dependency.

### Requirements

You need an **archive** endpoint. The census reads account state at historical blocks (`eth_getTransactionCount` at 2019/2021/2023/2025 heights), and pruned nodes don't keep that. Most free public RPCs will fail here; Alchemy, QuickNode, and a self-hosted Erigon all work.

### Cost

A full run is roughly **500,000 compute units** — under $0.25 on Alchemy's pay-as-you-go, and comfortably inside a free plan's monthly allowance. Runtime is 10–30 minutes, bounded by the per-second rate limit rather than by cost.

Expect the script to print `429` throttle events. That's normal: it paces itself against your account's real throughput and converges automatically.

---

## What it measures

**1. Ownership.** Replays every `Transfer` event from deployment to the snapshot block, in `(block, log_index)` order, to derive the owner of each token. Replaying logs rather than calling `ownerOf` 10,000 times pins the result to a block height so it doesn't drift between runs. The result is cross-checked against the contract's own `totalSupply()`; a mismatch is reported and means the census must not be published.

**2. Liveness.** For each externally-owned account, compares `eth_getTransactionCount` at four historical checkpoints against the snapshot. An unchanged nonce proves the address sent no transaction in that window.

**3. Contract type.** For addresses holding bytecode, hashes the deployed code. Contracts of the same kind share the hash exactly — every proxy from a given factory, every clone of a given implementation. This separates personal smart-contract wallets (many addresses, identical code, a few skulls each) from actual infrastructure (unique code, one instance).

### Buckets

| Bucket | Definition |
|---|---|
| `burned` | Owner is a known burn sink. The only permanent category. |
| `contract` | Address holds bytecode. Nonce-based dormancy is meaningless here, so it isn't applied. |
| `never_transacted` | EOA with nonce 0. Has never originated a transaction — the skull arrived, and nothing ever left. |
| `silent` | EOA whose nonce hasn't changed since a given checkpoint. Carries the date in `silent_since`. |
| `active` | EOA that sent a transaction after the most recent checkpoint. |

The buckets are mutually exclusive. `never_transacted` and `silent` are checked in that order, so an address with nonce 0 never lands in `silent`.

---

## Reading the results

Everything is written to `census_out/`:

| File | Contents |
|---|---|
| `summary.json` | Headline counts, silence breakdown by date, contract families, concentration, caveats |
| `owners.csv` | `token_id → owner → bucket → silent_since → mint_block` |
| `addresses.csv` | Per-address holdings, bucket, nonce at each checkpoint, code fingerprint |
| `transfers.jsonl` | Raw event cache. Resumable — a rerun only fetches new blocks |
| `CHECKSUMS.txt` | sha256 of each artifact |

Verify a published run byte-for-byte:

```bash
cd census_out && sha256sum -c CHECKSUMS.txt
```

---

## What these numbers do NOT prove

Read this before quoting anything.

**Silent is not lost.** A wallet with no outgoing transactions may be cold storage belonging to someone who remembers their seed phrase perfectly well. Cold storage and lost keys are indistinguishable from chain data — there is no on-chain signal that separates them. The script reports only what is observable: no transactions were sent. Nothing here should be described as a "lost" or "burned" supply.

**Silence is reversible.** Any dormant wallet can wake up with a single transaction. `burned` is the only category that can't change.

**Mainnet only.** An address silent on Ethereum may be in daily use on an L2 with the same keys. This is a real limitation of the method, not a rounding error.

**Fingerprints identify sameness, not purpose.** Identical bytecode proves two contracts are the same kind of thing. It does not prove what that thing is. Calling a family "personal wallets" is an interpretation based on the shape of the distribution (many addresses, few skulls each) — reasonable, but an interpretation.

**Results are pinned to a block.** They describe one moment. Rerunning six months later will give different numbers, and that's expected.

---

## Options

```
--rpc URL               RPC endpoint (or set ETH_RPC_URL)
--snapshot-block N      Pin to a block height. Always set this for a published
                        report. Defaults to chain tip minus 64.
--out DIR               Output directory (default: census_out)
--cups N                Target compute units per second (default: 400).
                        Auto-lowers on 429; raise it on a paid plan.
```

Rerunning against a **later** block reuses the transfer cache and fetches only new blocks. Rerunning against an **earlier** block is also safe: cached events above the snapshot are ignored rather than silently absorbed.

---

## Auditing this yourself

The checks worth making, in rough order of how much they'd change the answer:

1. **Does the replay reconcile?** The script compares its own token count against `totalSupply()` and prints the result. If those diverge, everything downstream is suspect.
2. **Are the checkpoint blocks right?** They're resolved by binary search on block timestamps, not by assuming a block time. Verify a couple against Etherscan.
3. **Is the nonce logic sound?** `eth_getTransactionCount` at block N is the number of transactions the address had originated by then. Equality across two blocks means nothing was sent between them.
4. **Are the burn addresses complete?** They're listed in `BURN_ADDRESSES` near the top. If you think one is missing, open an issue.
5. **Do the fingerprint families hold up?** `addresses.csv` carries the fingerprint per address. Pick any two sharing one, and compare their bytecode on Etherscan.

Found a methodological problem? Open an issue. Corrections get published — the figures in the article above were already revised down once, when a first pass conflated one year of quiet with seven.

---

## License

MIT. Fork it, point `CONTRACT` and `DEPLOY_BLOCK` at another collection, and the same census runs anywhere on Ethereum.
