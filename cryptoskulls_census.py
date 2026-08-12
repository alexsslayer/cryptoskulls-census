#!/usr/bin/env python3
"""
cryptoskulls_census.py
======================

Reproducible liveness census for the CryptoSkulls ERC-721 collection.

Design goal: anybody with an Ethereum archive RPC endpoint must be able to run
this file unmodified and obtain byte-identical output. Every classification is
derived from raw chain data only -- no third-party APIs, no heuristics that
cannot be re-checked.

Method
------
1. Replay every Transfer event from the deploy block to a FIXED snapshot block.
   Replaying logs (rather than calling ownerOf 10,000 times) means the result is
   pinned to a block height and does not drift between runs.
2. Bucket each resulting owner address:
     burned    -> owner is a known burn sink; token is provably destroyed
     contract  -> owner has bytecode; nonce-based dormancy does not apply
     EOA       -> classified by outgoing-transaction activity
3. For EOAs, compare eth_getTransactionCount at several historical checkpoints
   against the snapshot block. An unchanged nonce proves the address has sent
   no transaction in that window. This is a fact. It is NOT proof of key loss.

Requires an ARCHIVE node (historical eth_getTransactionCount). Free public
endpoints generally will not serve this; Alchemy / QuickNode / Erigon will.

Usage
-----
    export ETH_RPC_URL="https://..."
    python3 cryptoskulls_census.py

    # pin to an explicit block for a published report:
    python3 cryptoskulls_census.py --snapshot-block 23100000

Output (./census_out/)
    transfers.jsonl   raw Transfer log cache, resumable
    owners.csv        tokenId -> owner -> bucket
    addresses.csv     address -> skulls held -> bucket -> nonce checkpoints
    summary.json      headline numbers + concentration
    CHECKSUMS.txt     sha256 of each artifact, for third-party verification
"""

import argparse
import csv
import hashlib
import json
import os
import random
import re
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

import requests

# ---------------------------------------------------------------------------
# Constants -- do not change these between runs of a published report
# ---------------------------------------------------------------------------

CONTRACT = "0xc1caf0c19a8ac28c41fe59ba6c754e4b9bd54de9"

# Contract was verified on Etherscan 2019-05-20. Starting a little earlier than
# the true deploy costs a few seconds and removes any chance of missing mints.
DEPLOY_BLOCK = 7_700_000

# keccak256("Transfer(address,address,uint256)")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# Addresses from which a token can never return.
BURN_ADDRESSES = {
    "0x0000000000000000000000000000000000000000",
    "0x000000000000000000000000000000000000dead",
    "0x0000000000000000000000000000000000000001",
    CONTRACT.lower(),  # tokens sent to the collection contract itself
}

# Dormancy checkpoints. An EOA whose nonce at checkpoint == nonce at snapshot
# has sent nothing in between. Chosen as round UTC dates for legibility.
CHECKPOINTS = [
    ("2019-06-01", 1_559_347_200),
    ("2021-08-01", 1_627_776_000),
    ("2023-08-01", 1_690_848_000),
    ("2025-08-01", 1_754_006_400),
]

OUT_DIR = Path("census_out")

# ---------------------------------------------------------------------------
# JSON-RPC plumbing
# ---------------------------------------------------------------------------


class ThroughputError(RuntimeError):
    """Per-second capacity exceeded. Routine under load, not a failure."""


class RpcError(RuntimeError):
    """A JSON-RPC error returned by the node, with its numeric code preserved."""

    def __init__(self, code, message):
        self.code = code
        self.message = message
        super().__init__(f"rpc error {code}: {message}")


# Codes that mean "this exact request is invalid". Re-sending it unchanged will
# fail identically, so retrying only burns wall-clock time. The caller must
# change the request instead.
NON_RETRYABLE = {-32600, -32601, -32602}

# Alchemy (and several other providers) embed a workable block range in the
# error text when a getLogs response is too large. Using their suggestion beats
# blind halving: it lands on a valid span in one step.
SUGGESTED_RANGE = re.compile(r"\[\s*(0x[0-9a-fA-F]+)\s*,\s*(0x[0-9a-fA-F]+)\s*\]")

# Published Alchemy compute-unit costs. Providers meter per method, not per HTTP
# request, so batching cuts round trips but not cost -- and a batch's CU all
# lands in the same instant, which is what trips the per-second cap.
CU_COST = {
    "eth_blockNumber": 10,
    "eth_getBlockByNumber": 16,
    "eth_call": 26,
    "eth_getLogs": 75,
    "eth_getCode": 24,
    "eth_getTransactionCount": 26,
}
DEFAULT_CU = 26


class RPC:
    """JSON-RPC client with batching, retry, and client-side CUPS pacing."""

    def __init__(self, url, timeout=90, cups=400):
        self.url = url
        self.timeout = timeout
        self.session = requests.Session()
        self._id = 0
        self.calls = 0
        self.cu_spent = 0
        # Target compute-units-per-second. Halved on a 429 and recovered slowly,
        # so the script converges on whatever the account's real ceiling is
        # instead of needing it configured correctly up front.
        self.cups = float(cups)
        self.cups_ceiling = float(cups)
        self._tokens = float(cups)
        self._last = time.monotonic()
        self.throttle_events = 0

    def _next_id(self):
        self._id += 1
        return self._id

    def _throttle(self, cu):
        """Leaky-bucket pacing: sleep until `cu` fits in the per-second budget."""
        now = time.monotonic()
        self._tokens = min(self.cups, self._tokens + (now - self._last) * self.cups)
        self._last = now
        if self._tokens < cu:
            time.sleep((cu - self._tokens) / self.cups)
            self._tokens = 0.0
            self._last = time.monotonic()
        else:
            self._tokens -= cu

    def max_batch(self, method):
        """Largest batch of `method` that fits inside one second of budget."""
        return max(1, int(self.cups // CU_COST.get(method, DEFAULT_CU)))

    def call(self, method, params):
        return self.batch([(method, params)])[0]

    def batch(self, requests_list, retries=6):
        """requests_list: [(method, params), ...] -> [result, ...] in order."""
        if not requests_list:
            return []
        cu = sum(CU_COST.get(m, DEFAULT_CU) for m, _ in requests_list)
        payload = [
            {"jsonrpc": "2.0", "id": self._next_id(), "method": m, "params": p}
            for m, p in requests_list
        ]
        id_order = [item["id"] for item in payload]

        delay = 1.0
        for attempt in range(retries):
            self._throttle(cu)
            try:
                resp = self.session.post(self.url, json=payload, timeout=self.timeout)
                self.calls += len(payload)
                self.cu_spent += cu
                if resp.status_code in (429, 503):
                    raise ThroughputError(f"HTTP {resp.status_code}")
                resp.raise_for_status()
                data = resp.json()
                if isinstance(data, dict):  # node returned a single error object
                    err = data.get("error", {})
                    code, msg = err.get("code"), err.get("message", str(data))
                    if code == 429 or "capacity" in str(msg).lower():
                        raise ThroughputError(msg)
                    raise RpcError(code, msg)
                by_id = {item["id"]: item for item in data}
                out = []
                for rid in id_order:
                    item = by_id[rid]
                    if "error" in item:
                        err = item["error"]
                        code, msg = err.get("code"), err.get("message", "")
                        if code == 429 or "capacity" in str(msg).lower():
                            raise ThroughputError(msg)
                        raise RpcError(code, msg)
                    out.append(item["result"])
                # Sustained success earns a little of the budget back.
                self.cups = min(self.cups_ceiling, self.cups * 1.02)
                return out
            except ThroughputError:
                # Expected under load, not an error worth shouting about. Back
                # off the target rate itself rather than just waiting.
                self.throttle_events += 1
                # Never climb back to a rate that has already been refused:
                # otherwise recovery walks straight into the cap again, and the
                # run oscillates instead of settling.
                self.cups_ceiling = max(50.0, min(self.cups_ceiling, self.cups * 0.9))
                self.cups = max(25.0, self.cups * 0.5)
                self._tokens = 0.0
                time.sleep(delay + random.random() * 0.5)
                delay *= 1.6
                # The batch itself is what breached the per-second cap, so
                # resending it unchanged fails identically however long we wait.
                # Halve it and let each side re-enter the throttle separately.
                if len(requests_list) > 1:
                    mid = len(requests_list) // 2
                    return self.batch(requests_list[:mid], retries) + self.batch(
                        requests_list[mid:], retries
                    )
                if attempt == retries - 1:
                    raise
            except RpcError as exc:
                # A malformed-request error is the caller's problem to fix.
                if exc.code in NON_RETRYABLE:
                    raise
                if attempt == retries - 1:
                    raise
                sys.stderr.write(f"  retry {attempt + 1}/{retries}: {exc}\n")
                time.sleep(delay + random.random() * 0.5)
                delay *= 2
            except Exception as exc:  # noqa: BLE001 -- transport errors are retryable
                if attempt == retries - 1:
                    raise
                sys.stderr.write(f"  retry {attempt + 1}/{retries}: {exc}\n")
                time.sleep(delay + random.random() * 0.5)
                delay *= 2
        raise RuntimeError("unreachable")


def hex_to_int(value):
    return int(value, 16)


def topic_to_address(topic):
    """A 32-byte log topic holding a left-padded address -> checksum-free lower hex."""
    return "0x" + topic[-40:].lower()


# ---------------------------------------------------------------------------
# Step 1 -- collect Transfer events
# ---------------------------------------------------------------------------


def fetch_transfers(rpc, from_block, to_block, cache_path):
    """Stream Transfer logs into a resumable JSONL cache.

    Adaptive chunking: many providers cap eth_getLogs by block span or by result
    count, and the caps differ. Rather than hardcode a limit, halve on failure.
    """
    resume_from = from_block
    if cache_path.exists():
        with cache_path.open() as fh:
            for line in fh:
                try:
                    resume_from = max(resume_from, json.loads(line)["block"] + 1)
                except (json.JSONDecodeError, KeyError):
                    continue
        if resume_from > from_block:
            print(f"  resuming from block {resume_from:,}")

    span = 100_000
    written = 0
    with cache_path.open("a") as fh:
        cursor = resume_from
        while cursor <= to_block:
            end = min(cursor + span - 1, to_block)
            try:
                logs = rpc.call(
                    "eth_getLogs",
                    [
                        {
                            "address": CONTRACT,
                            "topics": [TRANSFER_TOPIC],
                            "fromBlock": hex(cursor),
                            "toBlock": hex(end),
                        }
                    ],
                )
            except RpcError as exc:
                # Providers cap eth_getLogs by block span, by response size, or
                # by log count -- and the caps differ between them. Rather than
                # hardcode any single limit, adapt to whatever the node reports.
                hint = SUGGESTED_RANGE.search(exc.message or "")
                if hint:
                    lo, hi = hex_to_int(hint.group(1)), hex_to_int(hint.group(2))
                    if lo <= cursor <= hi and hi > cursor:
                        span = hi - cursor + 1
                        print(f"  provider suggested {span:,}-block chunks    ")
                        continue
                if span <= 1_000:
                    raise
                span = max(1_000, span // 2)
                print(f"  narrowing chunk to {span:,} blocks    ")
                continue
            except Exception:  # noqa: BLE001
                if span <= 1_000:
                    raise
                span = max(1_000, span // 2)
                print(f"  narrowing chunk to {span:,} blocks    ")
                continue

            for log in logs:
                topics = log["topics"]
                # ERC-721 indexes tokenId (4 topics). A handful of 2019-era
                # contracts left it un-indexed (3 topics, id in data). Handle both
                # so the script cannot silently under-count.
                if len(topics) == 4:
                    token_id = hex_to_int(topics[3])
                elif len(topics) == 3 and len(log["data"]) >= 66:
                    token_id = hex_to_int(log["data"][:66])
                else:
                    continue  # ERC-20-shaped Transfer; not ours
                fh.write(
                    json.dumps(
                        {
                            "block": hex_to_int(log["blockNumber"]),
                            "log_index": hex_to_int(log["logIndex"]),
                            "from": topic_to_address(topics[1]),
                            "to": topic_to_address(topics[2]),
                            "token_id": token_id,
                        }
                    )
                    + "\n"
                )
                written += 1

            pct = 100 * (end - from_block) / max(1, to_block - from_block)
            print(f"  {cursor:,}-{end:,}  [{pct:5.1f}%]  {written:,} transfers", end="\r")
            cursor = end + 1

            if span < 100_000 and len(logs) < 2_000:
                # Widen cautiously once past a dense stretch. Doubling would
                # immediately re-trigger the cap and undo the progress.
                span = min(int(span * 1.5), 100_000)

    print()
    return written


def build_owners(cache_path, max_block):
    """Replay cached transfers in chain order -> final owner per tokenId.

    Events above max_block are ignored. The cache only ever grows, so a run
    pinned to an earlier snapshot than a previous run would otherwise silently
    absorb later transfers and break the block-height pinning.
    """
    events = []
    skipped = 0
    with cache_path.open() as fh:
        for line in fh:
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if ev["block"] > max_block:
                skipped += 1
                continue
            events.append(ev)
    if skipped:
        print(f"  ignored {skipped:,} cached transfers above snapshot block")
    # (block, log_index) is a total order over the chain; sorting makes the
    # result independent of the order chunks happened to arrive in.
    events.sort(key=lambda e: (e["block"], e["log_index"]))

    owners = {}
    mint_block = {}
    for ev in events:
        owners[ev["token_id"]] = ev["to"]
        if ev["from"] == "0x0000000000000000000000000000000000000000":
            mint_block.setdefault(ev["token_id"], ev["block"])
    return owners, mint_block, len(events)


# ---------------------------------------------------------------------------
# Step 2 -- classify holder addresses
# ---------------------------------------------------------------------------


def block_at_timestamp(rpc, target_ts, lo, hi):
    """Binary search for the first block at or after target_ts.

    Derived from chain data rather than an assumed block time, so it stays
    correct across the merge and any future timing changes.
    """
    while lo < hi:
        mid = (lo + hi) // 2
        blk = rpc.call("eth_getBlockByNumber", [hex(mid), False])
        if hex_to_int(blk["timestamp"]) < target_ts:
            lo = mid + 1
        else:
            hi = mid
    return lo


def fetch_codes(rpc, addresses, block_hex):
    """address -> (is_contract, code_fingerprint) at the snapshot block.

    The fingerprint is a hash of the deployed bytecode. Contracts of the same
    kind share it exactly -- every Safe proxy of a given version, every clone of
    a given implementation. Grouping by it turns an opaque 'contract' bucket
    into a countable list of wallet types, which matters because a personal
    smart-contract wallet is a person, while a vault or escrow is not.
    """
    result = {}
    addr_list = sorted(addresses)
    i = 0
    while i < len(addr_list):
        chunk = rpc.max_batch("eth_getCode")
        window = addr_list[i : i + chunk]
        codes = rpc.batch([("eth_getCode", [a, block_hex]) for a in window])
        for addr, code in zip(window, codes):
            is_contract = bool(code) and code != "0x"
            fingerprint = (
                hashlib.sha256(code.encode()).hexdigest()[:16] if is_contract else ""
            )
            result[addr] = (is_contract, fingerprint)
        i += len(window)
        print(f"  code: {i:,}/{len(addr_list):,}  ({rpc.cups:.0f} CU/s)   ", end="\r")
    print()
    return result


def fetch_nonces(rpc, addresses, block_hex, label=""):
    """address -> transaction count at a given block."""
    result = {}
    addr_list = sorted(addresses)
    i = 0
    while i < len(addr_list):
        # Re-read the batch size each pass: the throttle adapts during the run,
        # so a batch sized once at the start would keep tripping the cap.
        chunk = rpc.max_batch("eth_getTransactionCount")
        window = addr_list[i : i + chunk]
        nonces = rpc.batch(
            [("eth_getTransactionCount", [a, block_hex]) for a in window]
        )
        for addr, nonce in zip(window, nonces):
            result[addr] = hex_to_int(nonce)
        i += len(window)
        print(
            f"  nonce {label}: {i:,}/{len(addr_list):,}  ({rpc.cups:.0f} CU/s)   ",
            end="\r",
        )
    print()
    return result


def classify(addr, is_contract, nonce_now, nonce_at):
    """Return (bucket, silent_since_label).

    Buckets are deliberately descriptive, not interpretive. 'silent' states a
    verifiable fact about outgoing transactions. It does not assert key loss --
    a cold wallet and a lost wallet are indistinguishable from chain data, and
    the published report must say so.
    """
    if addr in BURN_ADDRESSES:
        return "burned", None
    if is_contract:
        return "contract", None
    if nonce_now == 0:
        # Never originated a single transaction. Strongest available signal of a
        # wallet nobody has ever operated: the skull arrived and nothing moved.
        return "never_transacted", "never"
    for label, _ts in CHECKPOINTS:
        if nonce_at.get(label) == nonce_now:
            return "silent", label
    return "active", None


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 16), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(
        description="Reproducible on-chain liveness census for the CryptoSkulls "
        "ERC-721 collection.",
        epilog=(
            "Requires an Ethereum ARCHIVE endpoint (historical "
            "eth_getTransactionCount).\n"
            "Pin --snapshot-block when publishing, so others reproduce your "
            "exact numbers.\n\n"
            "Example:\n"
            "  export ETH_RPC_URL='https://...'\n"
            "  python3 cryptoskulls_census.py --snapshot-block 25732506"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--rpc", default=os.environ.get("ETH_RPC_URL"))
    parser.add_argument(
        "--snapshot-block",
        type=int,
        default=None,
        help="pin the census to a block height; defaults to latest minus 64",
    )
    parser.add_argument("--out", default=str(OUT_DIR))
    parser.add_argument(
        "--cups",
        type=int,
        default=400,
        help="target compute units per second; lowered automatically on 429",
    )
    args = parser.parse_args()

    if not args.rpc:
        sys.exit("Set ETH_RPC_URL or pass --rpc. An ARCHIVE endpoint is required.")

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    rpc = RPC(args.rpc, cups=args.cups)

    latest = hex_to_int(rpc.call("eth_blockNumber", []))
    # Stay clear of the unfinalized tip so two runs minutes apart still agree.
    snapshot = args.snapshot_block or (latest - 64)
    if snapshot > latest:
        sys.exit(f"Snapshot block {snapshot:,} is ahead of the chain tip {latest:,}.")
    if snapshot > latest - 32:
        print(
            f"WARNING: block {snapshot:,} is within 32 of the tip {latest:,} and may "
            f"still reorg. Use an older block for a published report.\n"
        )
    snapshot_hex = hex(snapshot)
    snap_block = rpc.call("eth_getBlockByNumber", [snapshot_hex, False])
    snapshot_ts = hex_to_int(snap_block["timestamp"])
    snap_date = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(snapshot_ts))
    print(f"Snapshot block {snapshot:,} ({snap_date}), chain tip {latest:,}\n")

    print("[1/4] Collecting Transfer events")
    fetch_transfers(rpc, DEPLOY_BLOCK, snapshot, out_dir / "transfers.jsonl")
    owners, mint_block, n_events = build_owners(out_dir / "transfers.jsonl", snapshot)
    print(f"  {n_events:,} transfers -> {len(owners):,} distinct tokenIds\n")

    # Cross-check against the contract's own accounting. A mismatch means the
    # log replay is incomplete and the census must not be published.
    try:
        supply_hex = rpc.call(
            "eth_call", [{"to": CONTRACT, "data": "0x18160ddd"}, snapshot_hex]
        )
        total_supply = hex_to_int(supply_hex)
        live_tokens = sum(1 for o in owners.values() if o not in BURN_ADDRESSES)
        print(f"  totalSupply() reports {total_supply:,}; replay finds {live_tokens:,} unburned")
        if abs(total_supply - live_tokens) > 0:
            print("  NOTE: divergence -- reconcile before publishing\n")
        else:
            print("  replay reconciles exactly\n")
    except Exception as exc:  # noqa: BLE001
        print(f"  totalSupply() unavailable ({exc}); skipping cross-check\n")

    holders = {a for a in owners.values() if a not in BURN_ADDRESSES}
    print(f"[2/4] Resolving checkpoint block heights ({len(holders):,} holders)")
    checkpoint_blocks = {}
    for label, ts in CHECKPOINTS:
        if ts > snapshot_ts:
            continue
        blk = block_at_timestamp(rpc, ts, DEPLOY_BLOCK, snapshot)
        checkpoint_blocks[label] = blk
        print(f"  {label} -> block {blk:,}")
    print()

    print("[3/4] Reading account state")
    codes = fetch_codes(rpc, holders, snapshot_hex)
    eoas = {a for a in holders if not codes[a][0]}
    nonces_now = fetch_nonces(rpc, eoas, snapshot_hex, label="now")
    nonces_at = {}
    for label, blk in checkpoint_blocks.items():
        nonces_at[label] = fetch_nonces(rpc, eoas, hex(blk), label=label)
    print()

    print("[4/4] Classifying and writing report")
    addr_bucket = {}
    addr_silent = {}
    for addr in holders:
        at = {label: nonces_at[label].get(addr) for label in checkpoint_blocks}
        bucket, silent = classify(
            addr, codes[addr][0], nonces_now.get(addr, 0), at
        )
        addr_bucket[addr] = bucket
        addr_silent[addr] = silent

    holdings = Counter(owners.values())
    token_buckets = Counter()
    for token_id, owner in owners.items():
        token_buckets["burned" if owner in BURN_ADDRESSES else addr_bucket[owner]] += 1

    with (out_dir / "owners.csv").open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["token_id", "owner", "bucket", "silent_since", "mint_block"])
        for token_id in sorted(owners):
            owner = owners[token_id]
            bucket = "burned" if owner in BURN_ADDRESSES else addr_bucket[owner]
            writer.writerow(
                [
                    token_id,
                    owner,
                    bucket,
                    addr_silent.get(owner) or "",
                    mint_block.get(token_id, ""),
                ]
            )

    with (out_dir / "addresses.csv").open("w", newline="") as fh:
        writer = csv.writer(fh)
        header = [
            "address", "skulls_held", "bucket", "silent_since",
            "nonce_now", "code_fingerprint",
        ]
        header += [f"nonce_{label}" for label in checkpoint_blocks]
        writer.writerow(header)
        for addr, count in holdings.most_common():
            if addr in BURN_ADDRESSES:
                continue
            row = [
                addr,
                count,
                addr_bucket[addr],
                addr_silent.get(addr) or "",
                nonces_now.get(addr, ""),
                codes[addr][1],
            ]
            row += [nonces_at[label].get(addr, "") for label in checkpoint_blocks]
            writer.writerow(row)

    # Concentration: how much of each bucket rests on a handful of addresses.
    # If a bucket is dominated by two wallets, the headline number is one
    # judgement call away from collapsing, and readers deserve to see that.
    bucket_top = defaultdict(list)
    for addr, count in holdings.most_common():
        if addr in BURN_ADDRESSES:
            continue
        bucket_top[addr_bucket[addr]].append((addr, count))

    # How long has each silent holder been silent? "No outgoing since 2019" and
    # "no outgoing since 2025" are very different claims and must not be merged.
    silent_since_tokens = Counter()
    silent_since_addrs = Counter()
    for token_id, owner in owners.items():
        if owner in BURN_ADDRESSES:
            continue
        if addr_bucket[owner] == "silent":
            silent_since_tokens[addr_silent[owner]] += 1
    for addr, bucket in addr_bucket.items():
        if bucket == "silent":
            silent_since_addrs[addr_silent[addr]] += 1

    # Group contracts by bytecode fingerprint. Many identical fingerprints means
    # a common wallet factory (Safe and friends) -- i.e. people, not protocols.
    fp_addrs = defaultdict(list)
    for addr in holders:
        is_contract, fp = codes[addr]
        if is_contract:
            fp_addrs[fp].append(addr)
    contract_types = sorted(
        (
            {
                "fingerprint": fp,
                "contracts": len(addr_list_),
                "skulls": sum(holdings[a] for a in addr_list_),
                "example": sorted(addr_list_)[0],
            }
            for fp, addr_list_ in fp_addrs.items()
        ),
        key=lambda r: -r["contracts"],
    )

    summary = {
        "contract": CONTRACT,
        "snapshot_block": snapshot,
        "snapshot_timestamp": snapshot_ts,
        "checkpoint_blocks": checkpoint_blocks,
        "total_tokens": len(owners),
        "total_transfers": n_events,
        "distinct_holders": len(holders),
        "tokens_by_bucket": dict(token_buckets),
        "silent_since_tokens": dict(silent_since_tokens),
        "silent_since_addresses": dict(silent_since_addrs),
        "contract_types": contract_types[:25],
        "contract_types_total": len(contract_types),
        "addresses_by_bucket": dict(Counter(addr_bucket.values())),
        "concentration": {
            bucket: {
                "addresses": len(rows),
                "tokens": sum(c for _, c in rows),
                "top_10": [{"address": a, "skulls": c} for a, c in rows[:10]],
                "top_10_share_of_bucket": round(
                    sum(c for _, c in rows[:10]) / max(1, sum(c for _, c in rows)), 4
                ),
            }
            for bucket, rows in bucket_top.items()
        },
        "caveats": [
            "'silent' means no outgoing mainnet transaction in the window. It is "
            "not evidence of lost keys: a cold wallet and a lost wallet are "
            "indistinguishable from chain data.",
            "Nonce-based dormancy is not applied to contract addresses, where it "
            "carries no meaning.",
            "Activity on L2s or other chains is invisible here. An address silent "
            "on mainnet may be in daily use elsewhere.",
            "Only 'burned' is a claim of permanence. Every other bucket can change "
            "with a single transaction.",
        ],
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2))

    lines = [f"snapshot_block {snapshot}", f"contract {CONTRACT}", ""]
    for name in ("transfers.jsonl", "owners.csv", "addresses.csv", "summary.json"):
        lines.append(f"{sha256_file(out_dir / name)}  {name}")
    (out_dir / "CHECKSUMS.txt").write_text("\n".join(lines) + "\n")

    print(f"\n{'=' * 58}")
    print(f"CryptoSkulls census @ block {snapshot:,}")
    print("=" * 58)
    total = len(owners)
    for bucket, count in token_buckets.most_common():
        print(f"  {bucket:<18} {count:>6,}  ({100 * count / total:5.2f}%)")
    print("-" * 58)
    print(f"  {'total':<18} {total:>6,}")
    print(f"\n  RPC calls: {rpc.calls:,}   compute units: {rpc.cu_spent:,}")
    print(f"  Est. cost @ $0.45/M CU: ${rpc.cu_spent / 1e6 * 0.45:.3f}")
    print(f"  Throttle events: {rpc.throttle_events}  (final rate {rpc.cups:.0f} CU/s)")
    print(f"  Artifacts: {out_dir.resolve()}")
    print("  Verify with: sha256sum -c CHECKSUMS.txt\n")


if __name__ == "__main__":
    main()
