#!/usr/bin/env python3
"""
UNSEEN suspected-team-wallet watcher (READ-ONLY: reads the chain, never sends anything).

Every 15 minutes it:
  - reads UNSEEN Transfer events out of every watched wallet since the last check
  - classifies each one: SELL (into the pool / through a router) or MOVE (to another wallet)
  - follows MOVEs: a wallet that receives UNSEEN from a watched wallet is added to the watchlist
  - reads current balances and prints the cluster's total holding
  - prints an ALERT (and a Windows popup unless --no-popup) when anything leaves a watched wallet

Files (next to this script):
  unseen_watchlist.json   wallets watched + why (edit to add/remove; new ones are added automatically)
  unseen_watch_state.json last block checked
  unseen_watch_alerts.csv every outflow seen

Run:  python unseen_watch.py            (loops every 15 min; Ctrl+C to stop)
      python unseen_watch.py --once     (one check, then exit)
"""
import argparse, csv, json, os, sys, threading, time
from collections import defaultdict
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import montra_rewards_check as m   # reuses its RPC helpers (retries, batching, keccak)

HERE = os.path.dirname(os.path.abspath(__file__))
WATCHLIST = os.path.join(HERE, "unseen_watchlist.json")
STATE = os.path.join(HERE, "unseen_watch_state.json")
ALERTS = os.path.join(HERE, "unseen_watch_alerts.csv")

TOKEN = "0x6d1523348ad84210ee51d08676618ff5dd2b2819"
POOL_MANAGER = "0xe2e105d3f7209a9da11f83ccf3e7398a753823f1"
ROTATION_ROUTER = "0x7ea47a73f3c51c4b9d4230d2d4ecb3ed272a6227"
T_TRANSFER = m.topic("Transfer(address,address,uint256)")
T_SWAP = m.topic("Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)")              # Uniswap v4 PoolManager
T_MODIFY_LIQ = m.topic("ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)")
S_BALANCE = m.sel("balanceOf(address)")
S_SUPPLY = m.sel("totalSupply()")

CREATOR = "0xa1ef9624b5397f84e10edd8540a279aadb336d18"
PAIRED = ["0x1a9193d573426c3e2303a9a0cd2b65719985854f", "0x1d797b6cc34057ebcf1ce441bb999bc0ca8ae399",
          "0x3ea8976f6d552b31cb42638310961e85e03f3b80", "0x1e7ea45be7d511b5fdfd3f5915ab14f2bff45a46",
          "0x5287263576f82fd63cc156d3d33616d851a45fee"]
ROUTER_BUYERS = [
    "0xcb17c74e55182d4afdb638e871345507d0519b07", "0x0237b4adea8e4e3bebac26c7704d491afa4fcb70",
    "0xfeb06769d3e58fd391ed9f4684d9698aae0029ef", "0x059870ddca9014126d300e012e562c1b7e9463d8",
    "0x6e75e2dba1aeb6372d00bc5a6840a4b5267651ef", "0x648f960e3202d5278d38d4fa3d280e296bb62e2a",
    "0x6a6c7748031afce16a309b5410b47eb1579b279c", "0x784b02d64044e6377b14ad3f9e815ac1bb689727",
    "0xca45741d40c88fd621ad7f7c5ce9471d3a27a856", "0x7abc7cbef9c3c6dc899eba4ae82f80f2f718d678",
    "0x7b91637da5bac27b884577841912ced43b1dbbe7", "0x01f86ddca8ebd4114268e3910344dcbaf2d18427",
    "0xb710cceeabaee901df6dfd3067ea049d44d456d0", "0x9b2ebe3f75daff7d7d658154ef7e1a919e4d5106",
    "0x95b4c0a54c0c9ce187076488f53b2418ed873581", "0x5a7440e3d9b0f68fc3abfc6a8e8124a4adb9b426",
    "0x61304e16e2311bb5cd2867c4b8d9c49b4c4350f1", "0x562e7e359f825c5f113771d6fdad605ad01de17f",
    "0x901772f2ac9a5abd804d2578758f85a08c6bec6e", "0x4c68d6bd5290473e99a9a821e8902e365fd6b4d4",
    "0xa793b669538c2bc90a6d5278661b05605302e517", "0x3922025d8a77414f12b536433433cb8d53be1772",
    "0x02bf80aada196f336cea923bd8ef453d3d257a3e", "0xc0f0103fc9a1a677087f629fd5a83613903187b3",
    "0x26cd5abfdd3ed357bb09e9aab89e249bf52be77c", "0x3b21f47f8caccbd53c5173be00fd075220febf3f",
    "0x06415c0269fdbdefd4edd41768970e2d83a7e85a", "0x57585053af072b9908974ade72f2b1d6e51277a5",
    "0x0a55587d7adb8d8e85de916132d5e19a877b68d7", "0x2d39ceb33a2af67eb82fb136efe5e95a306f81d2",
    "0x360fc3b74b2d8b5a45b1a31cbd86300b620c6238", "0xb22eaeb7c50761907a6a39939c87c0a4fc4ae06d",
    "0x475b44f7f0e274f0798ad4811c59ad07f837bad6"]
VOID_SNIPERS = {"0x4c68d6bd5290473e99a9a821e8902e365fd6b4d4", "0xc0f0103fc9a1a677087f629fd5a83613903187b3"}

def load(path, default):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f: return json.load(f)
    return default

def save(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f: json.dump(obj, f, indent=1)
    os.replace(tmp, path)

def initial_watchlist():
    wl = {CREATOR: "creator"}
    for a in PAIRED: wl[a] = "rebuy paired with a bundle sell"
    for a in ROUTER_BUYERS: wl[a] = "rotation-router buyer" + (" + VOID launch sniper" if a in VOID_SNIPERS else "")
    return wl

def popup(text):
    if sys.platform != "win32": return
    import ctypes
    threading.Thread(target=lambda: ctypes.windll.user32.MessageBoxW(0, text, "UNSEEN watcher", 0x40000),
                     daemon=True).start()

def ntfy(topic, title, text, priority="high", tags="rotating_light"):
    """Push to the ntfy app (https://ntfy.sh): subscribe to the same topic on the phone."""
    if not topic: return
    import urllib.request
    req = urllib.request.Request(f"https://ntfy.sh/{topic}", data=text.encode("utf-8"), method="POST",
                                 headers={"Title": title, "Priority": priority, "Tags": tags})
    try: urllib.request.urlopen(req, timeout=30).read()
    except Exception as e: print(f"   ntfy push failed: {e}", flush=True)

def get_logs(wallets, frm, to):
    """Transfers OUT of watched wallets: token address + topic filter allows 100k-block ranges."""
    logs = []
    for k in range(0, len(wallets), 40):
        words = ["0x" + m.addr_word(a) for a in wallets[k:k + 40]]
        for s in range(frm, to + 1, 100_000):
            p = {"address": TOKEN, "topics": [T_TRANSFER, words],
                 "fromBlock": hex(s), "toBlock": hex(min(s + 99_999, to))}
            for i in range(10):
                try: logs += m.rpc("eth_getLogs", [p]); break
                except RuntimeError:
                    if i == 9: raise
                    time.sleep(5 + 5 * i)
    return logs

def price_usd():
    try: return float(m.http(f"{m.API}/api/tokens/{TOKEN}").get("priceUsd") or 0)
    except Exception: return 0.0

def check(args):
    wl = load(WATCHLIST, None) or initial_watchlist()
    state = load(STATE, {})
    head = int(m.rpc("eth_blockNumber", []), 16)
    frm = state.get("last_block", head - 1) + 1
    supply = int(m.rpc("eth_call", [{"to": TOKEN, "data": S_SUPPLY}, "latest"]), 16)
    px = price_usd()
    now = datetime.now().strftime("%Y-%m-%d %H:%M")

    alerts, new_wallets = [], {}
    if frm <= head:
        logs = get_logs(sorted(wl), frm, head)
        txs = sorted({l["transactionHash"] for l in logs})
        rcpts = dict(zip(txs, m.rpc_batch([("eth_getTransactionReceipt", [h]) for h in txs]))) if txs else {}
        def pool_events(h):
            ev = {lg["topics"][0] for lg in (rcpts.get(h) or {}).get("logs", [])
                  if lg["address"].lower() == POOL_MANAGER and lg["topics"]}
            return T_MODIFY_LIQ in ev, T_SWAP in ev
        code_cache = {}
        def is_wallet(a):
            if a not in code_cache:
                c = m.rpc("eth_getCode", [a, "latest"]) or "0x"
                code_cache[a] = c == "0x" or c.lower().startswith("0xef0100")
            return code_cache[a]
        for l in logs:
            src = "0x" + l["topics"][1][-40:]; dst = "0x" + l["topics"][2][-40:]
            amt = m.word_int(l["data"])
            lp, swap = pool_events(l["transactionHash"])
            if dst in wl: kind = "MOVE to watched wallet"
            elif lp and not swap: kind = "LP ADD"                     # tokens deposited as pool liquidity
            elif swap or dst == POOL_MANAGER or dst == ROTATION_ROUTER: kind = "SELL"
            elif is_wallet(dst):
                kind = "MOVE to new wallet"; new_wallets[dst] = f"received from {src[:10]} at block {int(l['blockNumber'], 16)}"
            else: kind = "TO CONTRACT (bridge/CEX/other pool?)"
            alerts.append({"time": now, "block": int(l["blockNumber"], 16), "kind": kind, "from": src, "to": dst,
                           "pct_supply": round(amt / supply * 100, 4), "usd": round(amt / 1e18 * px, 2),
                           "tx": l["transactionHash"], "why_watched": wl.get(src, "")})

    for a, why in new_wallets.items(): wl[a] = why
    addrs = sorted(wl)
    bals = m.rpc_batch([("eth_call", [{"to": TOKEN, "data": S_BALANCE + m.addr_word(a)}, "latest"]) for a in addrs])
    bal = {a: int(b or "0x0", 16) for a, b in zip(addrs, bals)}
    total = sum(bal.values())
    holders = sum(1 for v in bal.values() if v > 0)

    prev = state.get("total_pct")
    pct = total / supply * 100
    delta = f" ({pct - prev:+.3f} pts since last check)" if prev is not None else ""
    print(f"[{now}] blocks {frm}..{head} | {len(wl)} wallets watched, {holders} holding "
          f"{pct:.3f}% of UNSEEN (${total / 1e18 * px:,.0f}){delta}", flush=True)

    if alerts:
        new_file = not os.path.exists(ALERTS)
        with open(ALERTS, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(alerts[0].keys()))
            if new_file: w.writeheader()
            w.writerows(alerts)
        by_kind = defaultdict(lambda: [0.0, 0.0, 0])
        by_wallet = defaultdict(lambda: [0.0, 0.0, 0, set()])
        for a in alerts:
            print(f"   ALERT {a['kind']:<24} {a['from']} -> {a['to']}  {a['pct_supply']:.3f}% (${a['usd']:,.0f})  tx {a['tx']}", flush=True)
            k = by_kind[a["kind"].split(" (")[0]]; k[0] += a["pct_supply"]; k[1] += a["usd"]; k[2] += 1
            w = by_wallet[a["from"]]; w[0] += a["pct_supply"]; w[1] += a["usd"]; w[2] += 1; w[3].add(a["kind"].split(" (")[0])
        summary = " | ".join(f"{k}: {v[0]:.2f}% ${v[1]:,.0f} ({v[2]}x)" for k, v in sorted(by_kind.items(), key=lambda x: -x[1][0]))
        print(f"   SUMMARY {summary}", flush=True)
        msg = f"{len(alerts)} outflow(s) from watched wallets\n{summary}\ncluster now holds {pct:.3f}%\nsee unseen_watch_alerts.csv"
        if not args.no_popup: popup(msg)
        top = sorted(by_wallet.items(), key=lambda x: -x[1][0])[:8]
        lines = [f"{a[:8]}…: {'/'.join(sorted(v[3]))} {v[0]:.3f}% ${v[1]:,.0f} ({v[2]}x)" for a, v in top]
        if len(by_wallet) > 8: lines.append(f"+{len(by_wallet) - 8} more wallets")
        special = [k for k in by_kind if not k.startswith("SELL")]
        title = (f"UNSEEN !! {', '.join(special)} + " if special else "UNSEEN: ") + \
                f"{len(by_wallet)} wallets, {sum(v[0] for v in by_kind.values()):.2f}% out"
        ntfy(args.ntfy_topic, title, "\n".join(lines) + f"\n{summary}\nCluster now {pct:.2f}% (${total / 1e18 * px:,.0f})",
             priority="urgent" if special or pct - (prev or pct) < -0.5 else "high")

    # once a day (first check after 08:00 UTC): a quiet "still running" push, so silence never hides a dead watcher
    utc = datetime.utcnow()
    if utc.hour >= 8 and state.get("heartbeat") != utc.strftime("%Y-%m-%d"):
        ntfy(args.ntfy_topic, "UNSEEN watcher: daily check-in",
             f"Running. {len(wl)} wallets watched, {holders} holding {pct:.2f}% (${total / 1e18 * px:,.0f}).\n"
             f"Last check {now}. No push for a day = the watcher stopped.", priority="low", tags="heartbeat")
        state["heartbeat"] = utc.strftime("%Y-%m-%d")

    save(WATCHLIST, wl)
    state.update({"last_block": head, "total_pct": pct, "checked_at": now})
    save(STATE, state)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="one check, then exit")
    ap.add_argument("--every", type=int, default=15, help="minutes between checks (default 15)")
    ap.add_argument("--no-popup", action="store_true", help="console/CSV alerts only")
    ap.add_argument("--ntfy-topic", default=os.environ.get("NTFY_TOPIC"),
                    help="ntfy.sh topic for phone pushes (or env NTFY_TOPIC)")
    ap.add_argument("--test-push", action="store_true", help="send one test notification and exit")
    args = ap.parse_args()
    if args.test_push:
        ntfy(args.ntfy_topic, "UNSEEN watcher connected", "Test notification: alerts will arrive here.",
             priority="default", tags="white_check_mark"); return
    while True:
        try:
            check(args)
            st = load(STATE, {})
            if st.pop("failures", 0): save(STATE, st)
        except Exception as e:
            print(f"[{datetime.now():%H:%M}] check failed, will retry next cycle: {e}", flush=True)
            st = load(STATE, {}); st["failures"] = st.get("failures", 0) + 1; save(STATE, st)
            if st["failures"] in (4, 24):   # ~1h and ~6h of consecutive failures at 15-min cadence
                ntfy(args.ntfy_topic, "UNSEEN watcher: checks failing",
                     f"{st['failures']} failed checks in a row: {e}"[:300], priority="default", tags="warning")
        if args.once: break
        time.sleep(args.every * 60)

if __name__ == "__main__":
    main()
