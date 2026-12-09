#!/usr/bin/env python3
"""
Montra holder-rewards keeper: "is it worth it?" check (READ-ONLY, no wallet needed, sends nothing).

For Montra tokens that route fees to holders it measures, over a lookback window:
  - flow:   what reached holders' streams (RewardsDistributed.received + ReceiptParked.received)
  - pushes: what was pushed, by whom, the bounty earned (RewardsPushed: amount is net, bounty is the fee)
  - claims: what holders claimed themselves (RewardsClaimed)
  - cadence: median hours between push rounds per token
  - now:    earned() of pushable wallets (no code / EIP-7702) among top holders + recent push
            recipients, and the best batch whose 0.25% fee beats its gas (78k + 30.3k/wallet)
Every amount is valued in USD with the quote's price from the Montra API (quote.usd).

Logs are scanned by topic across ALL addresses (10k-block queries, up to 5 per batch), so one scan
covers every token; tokens with activity that are not in the top-N list are pulled in too.

Only Python 3.8+ standard library. Run:  python montra_rewards_check.py --days 7
Docs: montramarkets.xyz/docs/keepers, /docs/api, /docs/rpc, /docs/abis/events.json
"""
import argparse, csv, json, os, statistics, sys, time, urllib.request, urllib.error
from collections import defaultdict

RPC = "https://rpc.montramarkets.xyz"          # chain id 99901 (Elysium), gas in HYPE
API = "https://api.montramarkets.xyz"
REGISTRY = "0xf1e2fa75422f889e565f3142bdbf60b28dce2aa7"
FEE_BPS = 25                                   # 0.25% push fee
GAS_PER_BATCH = 78_000                         # docs: measured over 451 real batches
GAS_PER_WALLET = 30_300
GAS_FIRST_PUSH = 20_000                        # extra for a wallet never pushed before (typical)
ZERO = "0x" + "0" * 40
LOG_SPAN = 10_000                              # topic-only queries: 10k blocks max
LOG_CAP = 10_000                               # max logs per answer
LOG_BATCH = 5                                  # max eth_getLogs per batch
LOG_QPS = 8                                    # log query weight 10, budget 6000/min -> 10/s max

# ---------------------------------------------------------------- keccak256 (pure python)
_RC = [0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
       0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
       0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
       0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
       0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
       0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008]
_ROT = [[0, 36, 3, 41, 18], [1, 44, 10, 45, 2], [62, 6, 43, 15, 61], [28, 55, 25, 21, 56], [27, 20, 39, 8, 14]]
_M = (1 << 64) - 1

def _rol(x, n): return ((x << n) | (x >> (64 - n))) & _M if n else x

def _f(A):
    for rc in _RC:
        C = [A[x][0] ^ A[x][1] ^ A[x][2] ^ A[x][3] ^ A[x][4] for x in range(5)]
        D = [C[(x - 1) % 5] ^ _rol(C[(x + 1) % 5], 1) for x in range(5)]
        A = [[A[x][y] ^ D[x] for y in range(5)] for x in range(5)]
        B = [[0] * 5 for _ in range(5)]
        for x in range(5):
            for y in range(5):
                B[y][(2 * x + 3 * y) % 5] = _rol(A[x][y], _ROT[x][y])
        A = [[B[x][y] ^ ((~B[(x + 1) % 5][y]) & B[(x + 2) % 5][y]) for y in range(5)] for x in range(5)]
        A[0][0] ^= rc
    return A

def keccak256(data: bytes) -> bytes:
    rate = 136
    p = bytearray(data) + b"\x01" + b"\x00" * ((-len(data) - 1) % rate)
    p[-1] |= 0x80
    A = [[0] * 5 for _ in range(5)]
    for i in range(0, len(p), rate):
        blk = p[i:i + rate]
        for j in range(rate // 8):
            A[j % 5][j // 5] ^= int.from_bytes(blk[8 * j:8 * j + 8], "little")
        A = _f(A)
    return b"".join(A[j % 5][j // 5].to_bytes(8, "little") for j in range(4))

def sel(sig): return "0x" + keccak256(sig.encode()).hex()[:8]
def topic(sig): return "0x" + keccak256(sig.encode()).hex()

T_DISTRIBUTED = topic("RewardsDistributed(uint256,uint256,uint64)")
T_PARKED = topic("ReceiptParked(uint256,uint256)")
T_PUSHED = topic("RewardsPushed(address,address,uint256,uint256)")
T_CLAIMED = topic("RewardsClaimed(address,uint256)")
T_CREDITED = topic("RewardsCredited(address,uint256)")
S_EARNED_MANY = sel("earnedMany(address,address[])")
S_REG_GET = sel("get(bytes32)")

# ---------------------------------------------------------------- http / rpc
class Busy(Exception): pass

def http(url, body=None, tries=8):
    data = json.dumps(body).encode() if body is not None else None
    for i in range(tries):
        req = urllib.request.Request(url, data=data, headers={
            "content-type": "application/json", "user-agent": "montra-keeper-check/1.1"})
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (429, 503):
                wait = float(e.headers.get("retry-after") or 2 ** i)
                time.sleep(min(wait, 30)); continue
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(min(2 ** i, 30))
    raise RuntimeError(f"failed after retries: {url}")

def _is_busy(err):
    return isinstance(err, dict) and err.get("code") == -32005

def _retry_after(err):
    d = err.get("data") if isinstance(err, dict) else None
    ra = d.get("retryAfter") if isinstance(d, dict) else None
    return float(ra) if ra else 1.5

def rpc(method, params, tries=10):
    for i in range(tries):
        r = http(RPC, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        if "error" in r:
            if _is_busy(r["error"]):
                time.sleep(min(_retry_after(r["error"]) * (1 + i / 2), 30)); continue
            raise RuntimeError(f"{method}: {r['error']}")
        return r["result"]
    raise RuntimeError(f"{method}: still busy after {tries} tries")

def rpc_batch(calls, size=50):
    """calls: list of (method, params) -> list of results (None on a non-busy error). Retries busy replies."""
    out = [None] * len(calls)
    todo = list(range(len(calls)))
    tries = 0
    while todo and tries < 10:
        nxt = []
        for i in range(0, len(todo), size):
            idx = todo[i:i + size]
            body = [{"jsonrpc": "2.0", "id": k, "method": calls[k][0], "params": calls[k][1]} for k in idx]
            res = http(RPC, body)
            if isinstance(res, dict):
                if _is_busy(res.get("error")): nxt += idx; time.sleep(_retry_after(res["error"])); continue
                raise RuntimeError(f"batch error: {res}")
            by_id = {x.get("id"): x for x in res}
            for k in idx:
                x = by_id.get(k, {})
                if "error" in x and _is_busy(x["error"]): nxt.append(k)
                else: out[k] = x.get("result")
        if nxt: time.sleep(1.5 * (tries + 1))
        todo, tries = nxt, tries + 1
    return out

def addr_word(a): return a.lower().replace("0x", "").rjust(64, "0")
def word_int(h, i=0): return int(h[2 + 64 * i: 2 + 64 * (i + 1)] or "0", 16)

def scan_logs(topics0, frm, to):
    """Topic-only eth_getLogs over [frm, to] in 10k-block ranges, 5 per batch; splits a range that hits the cap."""
    ranges = [(s, min(s + LOG_SPAN - 1, to)) for s in range(frm, to + 1, LOG_SPAN)]
    ranges.reverse()                    # pop() from the end -> oldest first
    logs, done, total, t_start = [], 0, len(ranges), time.time()
    while ranges:
        chunk = [ranges.pop() for _ in range(min(LOG_BATCH, len(ranges)))]
        t0 = time.time()
        body = [{"jsonrpc": "2.0", "id": j, "method": "eth_getLogs",
                 "params": [{"topics": [topics0], "fromBlock": hex(a), "toBlock": hex(b)}]}
                for j, (a, b) in enumerate(chunk)]
        res = http(RPC, body)
        if isinstance(res, dict):       # whole batch refused
            if _is_busy(res.get("error")): ranges += chunk; time.sleep(_retry_after(res["error"])); continue
            raise RuntimeError(f"getLogs batch error: {res}")
        by_id = {x.get("id"): x for x in res}
        busy = False
        for j, (a, b) in enumerate(chunk):
            x = by_id.get(j, {})
            if "error" in x:
                if _is_busy(x["error"]): ranges.append((a, b)); busy = True; continue
                if b > a:               # too many results / range error -> split
                    mid = (a + b) // 2; ranges += [(mid + 1, b), (a, mid)]; total += 1; continue
                raise RuntimeError(f"getLogs {a}-{b}: {x['error']}")
            r = x.get("result") or []
            if len(r) >= LOG_CAP and b > a:
                mid = (a + b) // 2; ranges += [(mid + 1, b), (a, mid)]; total += 1; continue
            logs += r; done += 1
        if busy: time.sleep(2)
        time.sleep(max(0, len(chunk) / LOG_QPS - (time.time() - t0)))
        if done and done % 50 < LOG_BATCH:
            print(f"   logs: {done}/{total} ranges, {len(logs)} logs, {time.time() - t_start:.0f}s", flush=True)
    return logs

# ---------------------------------------------------------------- API helpers
def find_list(obj):
    if isinstance(obj, list): return obj
    if isinstance(obj, dict):
        for k in ("tokens", "items", "data", "results", "holders", "rows"):
            if k in obj:
                v = find_list(obj[k])
                if v is not None: return v
    return None

def pick(d, *keys, default=None):
    for k in keys:
        if isinstance(d, dict) and d.get(k) not in (None, ""): return d[k]
    return default

def as_addr(v):
    if isinstance(v, dict): v = pick(v, "address", "id", "token", "wallet", "holder")
    return v.lower() if isinstance(v, str) and v.startswith("0x") and len(v) == 42 else None

def card_to_token(it):
    """Token card -> our record. quote is {address, symbol, decimals, native, usd, ...}."""
    q = it.get("quote") or {}
    return {"address": as_addr(it.get("address")), "symbol": it.get("symbol") or "?",
            "recipientKind": it.get("recipientKind"),
            "quote": (as_addr(q.get("address")) or ZERO), "quoteSymbol": q.get("symbol") or "?",
            "quoteDecimals": int(q.get("decimals") if q.get("decimals") is not None else 18),
            "quoteNative": bool(q.get("native")), "quoteUsd": q.get("usd"),
            "volume24hUsd": it.get("volume24hUsd")}

def list_holder_tokens(max_tokens):
    tokens, page = [], 1
    while len(tokens) < max_tokens:
        res = http(f"{API}/api/tokens?route=holders&sort=volume&limit=100&page={page}")
        items = find_list(res) or []
        if page == 1 and not items:
            print("!! /api/tokens returned no list. Raw response head:\n", json.dumps(res)[:800]); sys.exit(1)
        tokens += [card_to_token(it) for it in items if as_addr(it.get("address"))]
        if len(items) < 100 or page >= (res.get("pages") or 1): break
        page += 1
    return tokens[:max_tokens]

def token_card(addr):
    try:
        res = http(f"{API}/api/tokens/{addr}")
    except Exception:
        return None
    card = res
    if isinstance(res, dict) and "quote" not in res:
        for k in ("token", "card", "data"):
            if isinstance(res.get(k), dict) and "quote" in res[k]: card = res[k]; break
    return card_to_token(card) if isinstance(card, dict) and "quote" in card else None

def top_holders(token, n=200):
    try:
        res = http(f"{API}/api/tokens/{token}/holders?limit={n}")
    except Exception as e:
        print(f"   holders API failed for {token}: {e}"); return []
    return [a for a in (as_addr(h) for h in (find_list(res) or [])) if a]

def hype_usd(cli_value, tokens):
    if cli_value: return cli_value, "cli"
    for t in tokens:
        if t["quoteNative"] and t["quoteUsd"]: return float(t["quoteUsd"]), "montra api"
    try:
        r = http("https://api.coingecko.com/api/v3/simple/price?ids=hyperliquid&vs_currencies=usd")
        return float(r["hyperliquid"]["usd"]), "coingecko"
    except Exception:
        print("!! could not fetch HYPE price; pass --hype-usd"); sys.exit(1)

# ---------------------------------------------------------------- chain reads
def earned_many(lens, token, holders):
    """LaunchLens.earnedMany(token, holders) in chunks of 200 -> list of ints."""
    calls, chunks = [], [holders[i:i + 200] for i in range(0, len(holders), 200)]
    for ch in chunks:
        data = (S_EARNED_MANY + addr_word(token) + hex(0x40)[2:].rjust(64, "0")
                + hex(len(ch))[2:].rjust(64, "0") + "".join(addr_word(h) for h in ch))
        calls.append(("eth_call", [{"to": lens, "data": data}, "latest"]))
    out = []
    for ch, r in zip(chunks, rpc_batch(calls, size=10)):
        if not r or r == "0x": out += [0] * len(ch); continue
        n = word_int(r, 1)
        out += [word_int(r, 2 + i) for i in range(n)]
    return out

_code_cache = {}
def pushable_mask(addrs):
    need = [a for a in addrs if a not in _code_cache]
    for a, c in zip(need, rpc_batch([("eth_getCode", [a, "latest"]) for a in need])):
        _code_cache[a] = c in (None, "0x", "") or (c or "").lower().startswith("0xef0100")
    return [_code_cache[a] for a in addrs]

def best_batch(wallets, gas_usd_per_unit, fee_mult_usd, pushed_before):
    """wallets: [(addr, earned)] -> (n_wallets, fee_usd, gas_usd, net_usd) of the best prefix by earned."""
    w = sorted(wallets, key=lambda x: -x[1])
    best = (0, 0.0, 0.0, 0.0)
    fee = gas = 0.0
    gas_units = GAS_PER_BATCH
    for k, (a, e) in enumerate(w, 1):
        fee += e * fee_mult_usd
        gas_units += GAS_PER_WALLET + (0 if a in pushed_before else GAS_FIRST_PUSH)
        gas = gas_units * gas_usd_per_unit
        if fee - gas > best[3]: best = (k, fee, gas, fee - gas)
    return best

def median(xs): return statistics.median(xs) if xs else None

# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=float, default=7, help="lookback window for flow/push/claim logs")
    ap.add_argument("--max-tokens", type=int, default=200, help="top holder-reward tokens by volume from the API")
    ap.add_argument("--holders", type=int, default=200, help="top holders per token to check (API max 200)")
    ap.add_argument("--extra-cap", type=int, default=300,
                    help="max tokens outside the top list that had reward events in the window to also include")
    ap.add_argument("--hype-usd", type=float, default=None)
    ap.add_argument("--no-pending", action="store_true", help="skip the earned()-now check")
    ap.add_argument("--csv", default=None)
    a = ap.parse_args()
    csv_path = a.csv or os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                     f"montra_rewards_check_{a.days:g}d.csv")

    assert sel("transfer(address,uint256)") == "0xa9059cbb", "keccak self-test failed"
    assert int(rpc("eth_chainId", []), 16) == 99901, "unexpected chain id"

    head = int(rpc("eth_blockNumber", []), 16)
    probe = max(1, head - 200_000)
    t_head = int(rpc("eth_getBlockByNumber", [hex(head), False])["timestamp"], 16)
    t_probe = int(rpc("eth_getBlockByNumber", [hex(probe), False])["timestamp"], 16)
    block_time = max((t_head - t_probe) / (head - probe), 0.01)
    cutoff = t_head - a.days * 86400
    frm = max(0, head - int(a.days * 86400 / block_time * 1.05))   # 5% margin, then filter by timestamp
    # eth_gasPrice quotes ~2x base fee; pushes actually pay base fee + a ~0.0015 gwei tip (Arbitrum-style)
    base_fee = int(rpc("eth_getBlockByNumber", ["latest", False]).get("baseFeePerGas") or "0x0", 16)
    gas_price = base_fee + 1_500_000 if base_fee else int(rpc("eth_gasPrice", []), 16)
    lens = "0x" + rpc("eth_call", [{"to": REGISTRY, "data": S_REG_GET + b"lens".hex().ljust(64, "0")},
                                   "latest"])[-40:]

    tokens = list_holder_tokens(a.max_tokens)
    hype, hype_src = hype_usd(a.hype_usd, tokens)
    gas_usd_unit = gas_price / 1e18 * hype
    print(f"head {head} | block time {block_time:.3f}s | window {a.days}d = blocks {frm}..{head} | lens {lens}")
    print(f"gas price {gas_price/1e9:.4f} gwei | HYPE ${hype:.4f} ({hype_src}) | one-wallet push "
          f"{(GAS_PER_BATCH + GAS_PER_WALLET) * gas_usd_unit:.6f} USD -> break-even payout "
          f"${(GAS_PER_BATCH + GAS_PER_WALLET) * gas_usd_unit * 10_000 / FEE_BPS:.4f} alone, "
          f"${GAS_PER_WALLET * gas_usd_unit * 10_000 / FEE_BPS:.4f}/wallet marginal in a big batch")
    print(f"{len(tokens)} top holder-reward tokens from the API\n")

    # ---- one log scan for every token
    print(f"scanning reward events, {(head - frm) // LOG_SPAN + 1} ranges ...", flush=True)
    logs = scan_logs([T_DISTRIBUTED, T_PARKED, T_PUSHED, T_CLAIMED, T_CREDITED], frm, head)
    logs = [lg for lg in logs if int(lg.get("blockTimestamp") or "0x0", 16) >= cutoff
            or not lg.get("blockTimestamp")]
    print(f"{len(logs)} reward events in window\n")

    by_token = defaultdict(list)
    for lg in logs: by_token[lg["address"].lower()].append(lg)
    known = {t["address"] for t in tokens}
    extras = sorted((x for x in by_token if x not in known), key=lambda x: -len(by_token[x]))
    if extras:
        print(f"{len(extras)} other addresses emitted reward events; adding up to {a.extra_cap} of them")
        for x in extras[:a.extra_cap]:
            c = token_card(x)
            if c and c["address"]: tokens.append(c); known.add(c["address"])
            time.sleep(0.05)
        missing = [x for x in extras if x not in known]
        if missing:
            print(f"   {len(missing)} emitters not included (cap or no card); "
                  f"{sum(len(by_token[x]) for x in missing)} of their events ignored")
    print()

    rows, pushers_usd, pushers_tx, pushers_tokens = [], defaultdict(float), defaultdict(set), defaultdict(set)
    for i, t in enumerate(tokens, 1):
        tok = t["address"]
        unit = 10 ** t["quoteDecimals"]
        px = t["quoteUsd"]                                  # USD per whole quote unit, may be None
        usd = (lambda x: x * px) if px is not None else (lambda x: None)

        distributed = parked = pushed_net = bounty = claimed = credited = 0
        n_push, by_pusher, pushed_holders = 0, defaultdict(int), set()
        push_times = set()
        for lg in by_token.get(tok, []):
            t0 = lg["topics"][0]
            if t0 == T_DISTRIBUTED:
                distributed += word_int(lg["data"], 0)
            elif t0 == T_PARKED:
                parked += word_int(lg["data"], 0)
            elif t0 == T_PUSHED:
                amt, bty = word_int(lg["data"], 0), word_int(lg["data"], 1)
                holder = "0x" + lg["topics"][1][-40:]; by = "0x" + lg["topics"][2][-40:]
                pushed_net += amt; bounty += bty; n_push += 1
                by_pusher[by] += bty; pushed_holders.add(holder)
                pushers_tx[by].add(lg["transactionHash"]); pushers_tokens[by].add(tok)
                ts = int(lg.get("blockTimestamp") or "0x0", 16) or int(t_head - (head - int(lg["blockNumber"], 16)) * block_time)
                push_times.add(ts)
            elif t0 == T_CLAIMED:
                claimed += word_int(lg["data"], 0)
            elif t0 == T_CREDITED:
                credited += word_int(lg["data"], 0)
        for p, v in by_pusher.items():
            pushers_usd[p] += (v / unit * px) if px is not None else 0

        # push rounds: pushes within 5 minutes of each other count as one round
        rounds = []
        for ts in sorted(push_times):
            if not rounds or ts - rounds[-1] > 300: rounds.append(ts)
        gaps_h = [(b - c) / 3600 for c, b in zip(rounds, rounds[1:])]
        hrs_since = (t_head - rounds[-1]) / 3600 if rounds else None

        # pending now
        pend_q = pend_contract_q = 0
        best = (0, 0.0, 0.0, 0.0)
        if not a.no_pending and t["quoteUsd"] is not None:
            cands = list(dict.fromkeys(top_holders(tok, a.holders) + sorted(pushed_holders)))
            if cands:
                earned = earned_many(lens, tok, cands)
                pos = [(h, e) for h, e in zip(cands, earned) if e > 0]
                mask = pushable_mask([h for h, _ in pos])
                pushable = [(h, e) for (h, e), ok in zip(pos, mask) if ok]
                pend_q = sum(e for _, e in pushable)
                pend_contract_q = sum(e for _, e in pos) - pend_q
                best = best_batch(pushable, gas_usd_unit, FEE_BPS / 10_000 / unit * px, pushed_holders)

        days = a.days
        flow = (distributed + parked) / unit
        row = {
            "symbol": t["symbol"], "token": tok, "quote": t["quoteSymbol"], "quote_usd": px,
            "flow_per_day": flow / days, "flow_per_day_usd": usd(flow / days),
            "max_bounty_per_day_usd": usd(flow / days * FEE_BPS / 10_000),
            "pushed_gross_per_day_usd": usd((pushed_net + bounty) / unit / days),
            "claimed_per_day_usd": usd(claimed / unit / days),
            "bounty_paid_per_day_usd": usd(bounty / unit / days),
            "pushes": n_push, "push_rounds": len(rounds),
            "median_hours_between_pushes": round(median(gaps_h), 2) if gaps_h else None,
            "hours_since_last_push": round(hrs_since, 2) if hrs_since is not None else None,
            "top_pusher": max(by_pusher, key=by_pusher.get) if by_pusher else "",
            "top_pusher_share": round(max(by_pusher.values()) / bounty, 3) if bounty else None,
            "pending_pushable_now_usd": usd(pend_q / unit),
            "pending_in_contracts_now_usd": usd(pend_contract_q / unit),
            "profitable_wallets_now": best[0], "profitable_fee_now_usd": best[1],
            "profitable_gas_now_usd": best[2], "profitable_net_now_usd": best[3],
            "volume24h_usd": t.get("volume24hUsd"),
        }
        rows.append(row)
        f = lambda v: f"{v:,.2f}" if isinstance(v, (int, float)) else "n/a"
        print(f"[{i}/{len(tokens)}] {t['symbol'][:12]:<12} {t['quoteSymbol'][:6]:<6} flow/d ${f(row['flow_per_day_usd'])}"
              f" | pushes {n_push} in {len(rounds)} rounds, med gap {row['median_hours_between_pushes']}h"
              f" | pending ${f(row['pending_pushable_now_usd'])} | best batch {best[0]}w net ${best[3]:.4f}", flush=True)

    rows.sort(key=lambda r: r["flow_per_day_usd"] or 0, reverse=True)
    if rows:
        with open(csv_path, "w", newline="", encoding="utf-8-sig") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)

    s = lambda k, rs=rows: sum((r[k] or 0) for r in rs)
    unpriced = [r for r in rows if r["quote_usd"] is None and r["flow_per_day"]]
    print(f"\n================ SUMMARY ({a.days:g}d window, {len(rows)} tokens, USD) ================")
    print(f"holder-reward flow per day:              ${s('flow_per_day_usd'):,.2f}")
    hype_rows = [r for r in rows if r["quote"] == "HYPE"]
    print(f"   of which HYPE-quoted:                 ${s('flow_per_day_usd', hype_rows):,.2f}")
    for q, v in sorted(((q, sum(r['flow_per_day_usd'] or 0 for r in rows if r['quote'] == q))
                        for q in {r['quote'] for r in rows}), key=lambda x: -x[1])[:6]:
        print(f"      {q:<10} ${v:,.2f}")
    print(f"MAX keeper bounty per day (0.25%):       ${s('max_bounty_per_day_usd'):,.2f}  (before gas, every payout pushed)")
    print(f"actually pushed per day (gross):         ${s('pushed_gross_per_day_usd'):,.2f}")
    print(f"claimed by holders per day:              ${s('claimed_per_day_usd'):,.2f}")
    print(f"bounty actually paid per day:            ${s('bounty_paid_per_day_usd'):,.4f}")
    if unpriced: print(f"   ({len(unpriced)} tokens with flow but no quote price, left out of USD totals)")
    prof = [r for r in rows if r["profitable_net_now_usd"] > 0]
    print(f"profitable to push RIGHT NOW (net):      ${s('profitable_net_now_usd'):,.4f}  "
          f"(fees ${s('profitable_fee_now_usd'):,.4f} - gas ${s('profitable_gas_now_usd'):,.4f}, "
          f"{int(s('profitable_wallets_now'))} wallets in {len(prof)} tokens)")
    print(f"pending pushable now (all, top holders): ${s('pending_pushable_now_usd'):,.2f}  "
          f"-> 0.25% = ${s('pending_pushable_now_usd') * FEE_BPS / 10_000:,.4f}")
    for r in sorted(prof, key=lambda r: -r["profitable_net_now_usd"])[:5]:
        print(f"      {r['symbol'][:14]:<14} {r['profitable_wallets_now']} wallets net ${r['profitable_net_now_usd']:.4f}")

    if pushers_usd:
        tot = sum(pushers_usd.values()) or 1
        print("who earns the bounties (USD share):")
        for p, v in sorted(pushers_usd.items(), key=lambda x: -x[1])[:8]:
            print(f"   {p}  ${v:,.4f}  ({v/tot:.1%})  {len(pushers_tx[p])} txs, {len(pushers_tokens[p])} tokens")
    meds = [r["median_hours_between_pushes"] for r in rows if r["median_hours_between_pushes"] is not None]
    w_meds = [r for r in rows if r["median_hours_between_pushes"] is not None and r["flow_per_day_usd"]]
    print(f"median hours between push rounds: median over {len(meds)} tokens = {median(meds)}")
    if w_meds:
        top = sorted(w_meds, key=lambda r: -r["flow_per_day_usd"])[:20]
        print(f"   top-20 tokens by flow: median {median([r['median_hours_between_pushes'] for r in top])}h")
    print(f"tokens with flow but no push in window:  {sum(1 for r in rows if r['flow_per_day'] and not r['pushes'])}")
    print(f"\nper-token table written to {csv_path}")

if __name__ == "__main__":
    main()
