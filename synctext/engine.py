#!/usr/bin/env python3
"""SyncTXT always-on engine (anomaly-triggered, true to the original).

Runs on a schedule. Each run generates one random event generator trial
(200 random bits) for every second since the last run and watches the
stream through three sliding windows (1 min, 10 min, 1 hour). When any
window deviates from chance beyond the trigger threshold, a message is
picked with a fresh drand beacon sample and pushed to phones via ntfy.
There is no timer: if the stream stays random, nothing is sent, for days
if need be. Smaller deviations are logged as notable but send nothing.

Usage: engine.py <state.json in> <output dir>
"""
import json
import math
import os
import secrets
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CFG = json.load(open(os.path.join(HERE, "config.json")))
LIBRARY = json.load(open(os.path.join(HERE, "messages.json")))
RESERVE = json.load(open(os.path.join(HERE, "reserve.json")))

BITS, MEAN, VAR = 200, 100, 50
SD = math.sqrt(VAR)
WINDOWS = CFG["windows"]                 # seconds, e.g. [60, 600, 3600]
HIST = max(WINDOWS)
TRIGGER_Z = CFG["trigger_z"]             # message threshold
NOTABLE_Z = CFG["notable_z"]             # logged only
TRIGGER_COOLDOWN = CFG["trigger_cooldown_seconds"]
NOTABLE_COOLDOWN = CFG["notable_cooldown_seconds"]
MAX_CATCHUP = 86400
STATE_VERSION = 2
DRAND = "https://api.drand.sh/52db9ba70e0cc0f6eaf7803dd07447a1f5477735fd3f661792ba94600c84e971/public/latest"


def trial():
    return int.from_bytes(os.urandom(BITS // 8), "big").bit_count()


def p_two(z):
    return math.erfc(abs(z) / math.sqrt(2))


def fmt_p(p):
    return f"{p:.1e}" if p < 0.001 else f"{p:.3f}"


def wname(w):
    return f"{w // 3600} hour" if w >= 3600 else (f"{w // 60} minute" if w >= 60 else f"{w} second")


def fresh_state(now):
    return {
        "version": STATE_VERSION, "started_at": now, "last_ts": now - 1,
        "trials": 0, "cum": 0, "hist": [], "sums": {str(w): 0 for w in WINDOWS},
        "recent": [], "last_trigger": 0, "last_notable": 0,
        "walk": [[now, 0, 0.0]], "minute_peak": 0.0, "now_z": {},
        "events": [], "messages": [], "runs": 0, "pending": [],
        "retired": [], "promoted": [],
    }


def event(st, ts, text, kind):
    st["events"].insert(0, {"ts": ts, "text": text, "kind": kind, "hot": kind != "info"})
    del st["events"][100:]


def step(st, ts):
    ones = trial()
    dev = ones - MEAN
    st["trials"] += 1
    st["cum"] += dev
    hist = st["hist"]
    hist.append(dev)
    sums = st["sums"]
    n = len(hist)
    best_z, best_w = 0.0, None
    for w in WINDOWS:
        k = str(w)
        sums[k] += dev
        if n > w:
            sums[k] -= hist[n - 1 - w]
        if n >= w:
            z = sums[k] / math.sqrt(VAR * w)
            if abs(z) > abs(best_z):
                best_z, best_w = z, w
    if n > HIST:
        del hist[: n - HIST]
    st["recent"].append(dev)
    del st["recent"][:-90]
    st["minute_peak"] = max(st["minute_peak"], abs(best_z))

    if best_w is not None and abs(best_z) >= NOTABLE_Z:
        desc = f"{wname(best_w)} window z = {best_z:+.2f}, p = {fmt_p(p_two(best_z))}"
        if abs(best_z) >= TRIGGER_Z and ts - st["last_trigger"] >= TRIGGER_COOLDOWN:
            st["last_trigger"] = ts
            st["last_notable"] = ts
            event(st, ts, "Anomaly: " + desc, "trigger")
            st["pending"].append({"due": ts, "z": round(best_z, 2), "window": best_w})
        elif ts - st["last_notable"] >= NOTABLE_COOLDOWN and ts - st["last_trigger"] >= NOTABLE_COOLDOWN:
            st["last_notable"] = ts
            event(st, ts, "Notable: " + desc + " (below trigger)", "notable")

    if ts % 60 == 0:
        st["walk"].append([ts, st["cum"], round(st["minute_peak"], 2)])
        del st["walk"][:-1440]
        st["minute_peak"] = 0.0


def beacon():
    try:
        req = urllib.request.Request(DRAND, headers={"User-Agent": "synctxt-engine"})
        with urllib.request.urlopen(req, timeout=8) as r:
            j = json.load(r)
        return j["randomness"], f"drand round {j['round']}"
    except Exception:
        return secrets.token_hex(32), "local fallback"


def active_pool(st):
    retired = set(st["retired"])
    seen, pool = set(), []
    for m in LIBRARY + st["promoted"]:
        if m not in retired and m not in seen:
            seen.add(m)
            pool.append(m)
    return pool


def reserve_left(st):
    used = set(st["retired"]) | set(st["promoted"]) | set(LIBRARY)
    return [r for r in RESERVE if r not in used]


def choose(hexstr, offset, items):
    """Unbiased pick from items using 32-bit chunks of beacon randomness."""
    limit = (4294967296 // len(items)) * len(items)
    for i in range(offset, len(hexstr) - 7, 8):
        n = int(hexstr[i:i + 8], 16)
        if n < limit:
            return items[n % len(items)], i + 8
    extra = secrets.token_hex(32)
    return choose(extra, 0, items)[0], len(hexstr)


def pick_and_replace(st, hexstr):
    pool = active_pool(st)
    if not pool:
        return None, None
    text, nxt = choose(hexstr, 0, pool)
    st["retired"].append(text)
    spare = reserve_left(st)
    replacement = None
    if spare:
        replacement, _ = choose(hexstr, nxt, spare)
        st["promoted"].append(replacement)
    return text, replacement


def push(text):
    topic = CFG.get("ntfy_topic")
    if not topic or os.environ.get("NO_PUSH"):
        return False
    req = urllib.request.Request(
        f"https://ntfy.sh/{topic}", data=text.encode("utf-8"), method="POST",
        headers={"Title": "Synchronicity", "Tags": "sparkles", "Click": CFG["page"]},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return 200 <= r.status < 300
    except Exception as e:
        print("push failed:", e, file=sys.stderr)
        return False


def deliver(st, trig):
    now = int(time.time())
    hexstr, source = beacon()
    text, replacement = pick_and_replace(st, hexstr)
    if text is None:
        event(st, now, "Anomaly detected, but every message has been used. Add more to continue.", "info")
        return
    sent = push(text)
    st["messages"].insert(0, {
        "ts": now, "due": trig["due"], "text": text, "source": source,
        "z": trig["z"], "window": trig["window"], "trials": st["trials"], "pushed": sent,
    })
    del st["messages"][300:]
    event(st, now, f"Message sent, picked by {source}" + ("" if sent else " (push failed)"), "info")
    if replacement:
        event(st, now, "That message is retired for good. A new one from the reserve took its place.", "info")
    else:
        event(st, now, "That message is retired for good. The reserve is empty, so the pool shrinks by one.", "info")
    print("delivered:", text, "|", source, "|", "pushed" if sent else "not pushed")


def main():
    src, out_dir = sys.argv[1], sys.argv[2]
    now = int(time.time())
    try:
        st = json.load(open(src))
        if st.get("version") != STATE_VERSION:
            raise ValueError
    except Exception:
        st = fresh_state(now)
        event(st, now, "Engine started. Messages now come only from anomalies in the stream.", "info")

    st.setdefault("retired", [])
    st.setdefault("promoted", [])
    gap = now - st["last_ts"]
    if gap > MAX_CATCHUP:
        event(st, now, f"Engine was offline {gap // 3600} h; resuming the stream", "info")
        st["last_ts"] = now - MAX_CATCHUP

    for ts in range(st["last_ts"] + 1, now + 1):
        step(st, ts)

    for trig in st["pending"]:
        deliver(st, trig)
    st["pending"] = []

    n = len(st["hist"])
    st["now_z"] = {str(w): (round(st["sums"][str(w)] / math.sqrt(VAR * w), 2) if n >= w else None) for w in WINDOWS}
    st["events"].sort(key=lambda e: e["ts"], reverse=True)
    st["last_ts"] = now
    st["runs"] += 1
    st["last_run"] = now
    st["config"] = {
        "ntfy_topic": CFG.get("ntfy_topic"), "trigger_z": TRIGGER_Z, "notable_z": NOTABLE_Z,
        "windows": WINDOWS, "expected_per_day": CFG.get("expected_per_day"),
    }
    st["pool"] = {"active": len(active_pool(st)), "retired": len(st["retired"]), "reserve": len(reserve_left(st))}

    os.makedirs(os.path.join(out_dir, "synctext"), exist_ok=True)
    with open(os.path.join(out_dir, "synctext", "state.json"), "w") as f:
        json.dump(st, f, separators=(",", ":"))
    z = st["cum"] / math.sqrt(VAR * st["trials"]) if st["trials"] else 0
    print(f"run {st['runs']}: +{gap} trials, total {st['trials']}, all-time z {z:.2f}")


if __name__ == "__main__":
    main()
