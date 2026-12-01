#!/usr/bin/env python3
"""SyncTXT always-on engine.

Runs on a schedule. Each run generates one random event generator trial
(200 random bits) for every second that has passed since the last run,
runs the statistics engine and the dynamic countdown over them, and when
the countdown reaches zero, picks a message with a fresh drand beacon
sample and pushes it to phones through ntfy.

Usage: engine.py <state.json in> <output dir>
"""
import json
import math
import os
import secrets
import sys
import time
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
CFG = json.load(open(os.path.join(HERE, "config.json")))
LIBRARY = json.load(open(os.path.join(HERE, "messages.json")))

BITS, MEAN, VAR = 200, 100, 50
SD = math.sqrt(VAR)
WIN = 60
MAX_CATCHUP = 86400  # never generate more than a day of trials in one run
DRAND = "https://api.drand.sh/52db9ba70e0cc0f6eaf7803dd07447a1f5477735fd3f661792ba94600c84e971/public/latest"


def uniform():
    return secrets.randbits(32) / 4294967296


def trial():
    return int.from_bytes(os.urandom(BITS // 8), "big").bit_count()


def p_two(z):
    return math.erfc(abs(z) / math.sqrt(2))


def fmt_p(p):
    return f"{p:.1e}" if p < 0.001 else f"{p:.3f}"


def fmt_dur(s):
    s = max(0, int(round(s)))
    h, m = divmod(s, 3600)
    m, sec = divmod(m, 60)
    return f"{h}:{m:02d}:{sec:02d}" if h else f"{m}:{sec:02d}"


class Engine:
    def __init__(self, st):
        self.st = st

    def event(self, ts, text, hot=True):
        self.st["events"].insert(0, {"ts": ts, "text": text, "hot": hot})
        del self.st["events"][80:]

    def arm(self, ts):
        lo, hi = CFG["min_seconds"], CFG["max_seconds"]
        target = lo + uniform() * (hi - lo)
        self.st["target"] = target
        self.st["remaining"] = target
        self.st["armed_at"] = ts
        self.event(ts, f"Countdown armed at {fmt_dur(target)}", hot=False)

    def can_fire(self, key, gap):
        cd = self.st["cooldown"]
        if cd.get(key, -10**12) + gap > self.st["trials"]:
            return False
        cd[key] = self.st["trials"]
        return True

    def anomaly(self, ts, text, strength):
        cut = 0.1 + 0.2 * uniform()
        before = self.st["remaining"]
        self.st["remaining"] = max(3.0, before * (1 - cut * strength))
        moved = before - self.st["remaining"]
        suffix = f", delivery pulled in {fmt_dur(moved)}" if moved >= 1 else ""
        self.event(ts, text + suffix)

    def step(self, ts):
        st = self.st
        ones = trial()
        dev = ones - MEAN
        st["trials"] += 1
        st["cum"] += dev
        st["recent"].append(dev)
        del st["recent"][:-90]
        st["window"].append(dev)
        del st["window"][:-WIN]

        sign = (dev > 0) - (dev < 0)
        if sign and sign == st["run_sign"]:
            st["run_len"] += 1
        else:
            st["run_sign"], st["run_len"] = sign, (1 if sign else 0)

        zt = dev / SD
        if abs(zt) >= 3.29 and self.can_fire("trial", 60):
            self.anomaly(ts, f"Single trial {ones}/200, z = {zt:.2f}, p = {fmt_p(p_two(zt))}", 0.6)
        if len(st["window"]) == WIN:
            wz = sum(st["window"]) / math.sqrt(VAR * WIN)
            if abs(wz) >= 3.0 and self.can_fire("window", 120):
                self.anomaly(ts, f"60 second window z = {wz:.2f}, p = {fmt_p(p_two(wz))}", 1.0)
        if st["run_len"] == 12 and self.can_fire("run", 60):
            side = "above" if st["run_sign"] > 0 else "below"
            self.anomaly(ts, f"Run of 12 trials all {side} chance, p = {fmt_p(0.5 ** 11)}", 0.8)

        # dynamic countdown: every trial nudges the delivery time
        scale = (CFG["max_seconds"] - CFG["min_seconds"]) / 600
        st["remaining"] = max(0.0, st["remaining"] - 1 - dev * 0.45 * scale)

        if ts % 60 == 0:
            st["walk"].append([ts, st["cum"]])
            del st["walk"][:-1440]


def beacon():
    try:
        req = urllib.request.Request(DRAND, headers={"User-Agent": "synctxt-engine"})
        with urllib.request.urlopen(req, timeout=8) as r:
            j = json.load(r)
        return j["randomness"], f"drand round {j['round']}"
    except Exception:
        return secrets.token_hex(32), "local fallback"


def pick(hexstr, recent):
    limit = (4294967296 // len(LIBRARY)) * len(LIBRARY)
    for i in range(0, len(hexstr) - 7, 8):
        n = int(hexstr[i:i + 8], 16)
        if n >= limit:
            continue
        txt = LIBRARY[n % len(LIBRARY)]
        if txt not in recent:
            return txt
    return LIBRARY[int(hexstr[:8], 16) % len(LIBRARY)]


def push(text):
    if os.environ.get("NO_PUSH"): return False
    topic = CFG.get("ntfy_topic")
    if not topic:
        return False
    req = urllib.request.Request(
        f"https://ntfy.sh/{topic}",
        data=text.encode("utf-8"),
        method="POST",
        headers={"Title": "Synchronicity", "Tags": "sparkles", "Click": CFG["page"]},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return 200 <= r.status < 300
    except Exception as e:
        print("push failed:", e, file=sys.stderr)
        return False


def quiet(now):
    tz = ZoneInfo(CFG.get("timezone", "UTC"))
    h = datetime.fromtimestamp(now, tz).hour
    a, b = CFG.get("quiet_start_hour"), CFG.get("quiet_end_hour")
    if a is None or b is None:
        return False
    return (h >= a or h < b) if a > b else (a <= h < b)


def deliver(eng, due_ts):
    st = eng.st
    now = int(time.time())
    hexstr, source = beacon()
    recent = {m["text"] for m in st["messages"][:8]}
    text = pick(hexstr, recent)
    z = st["cum"] / math.sqrt(VAR * st["trials"]) if st["trials"] else 0.0
    hushed = quiet(now)
    sent = False if hushed else push(text)
    st["messages"].insert(0, {
        "ts": now, "due": due_ts, "text": text, "source": source,
        "z": round(z, 2), "trials": st["trials"], "pushed": sent, "quiet": hushed,
    })
    del st["messages"][200:]
    note = " (quiet hours, no alert)" if hushed else ("" if sent else " (push failed)")
    eng.event(now, f"Message delivered, picked by {source}{note}", hot=False)
    print("delivered:", text, "|", source, "| pushed" if sent else "| not pushed")


def fresh_state(now):
    return {
        "version": 1, "started_at": now, "last_ts": now - 1, "trials": 0, "cum": 0,
        "window": [], "recent": [], "run_sign": 0, "run_len": 0, "cooldown": {},
        "remaining": 0.0, "target": 0.0, "armed_at": now,
        "walk": [[now, 0]], "events": [], "messages": [], "runs": 0,
    }


def main():
    src, out_dir = sys.argv[1], sys.argv[2]
    now = int(time.time())
    try:
        st = json.load(open(src))
        if st.get("version") != 1:
            raise ValueError
    except Exception:
        st = fresh_state(now)

    eng = Engine(st)
    if not st["target"]:
        eng.event(now, "Engine started. The stream is now always on.", hot=False)
        eng.arm(now)

    gap = now - st["last_ts"]
    if gap > MAX_CATCHUP:
        eng.event(now, f"Engine was offline {fmt_dur(gap)}; resuming the stream", hot=False)
        st["last_ts"] = now - MAX_CATCHUP

    delivered = False
    for ts in range(st["last_ts"] + 1, now + 1):
        eng.step(ts)
        if st["remaining"] <= 0 and not delivered:
            deliver(eng, ts)
            eng.arm(now)
            delivered = True
    # A second delivery due in the same run waits at zero and goes out first thing next run.
    st["events"].sort(key=lambda e: e["ts"], reverse=True)
    st["last_ts"] = now
    st["runs"] += 1
    st["last_run"] = now
    st["next_eta"] = now + st["remaining"]
    st["config"] = {"label": CFG["label"], "ntfy_topic": CFG.get("ntfy_topic"),
                    "quiet": [CFG.get("quiet_start_hour"), CFG.get("quiet_end_hour")]}

    os.makedirs(os.path.join(out_dir, "synctext"), exist_ok=True)
    with open(os.path.join(out_dir, "synctext", "state.json"), "w") as f:
        json.dump(st, f, separators=(",", ":"))
    z = st["cum"] / math.sqrt(VAR * st["trials"]) if st["trials"] else 0
    print(f"run {st['runs']}: +{gap} trials, total {st['trials']}, z {z:.2f}, next in {fmt_dur(st['remaining'])}")


if __name__ == "__main__":
    main()
