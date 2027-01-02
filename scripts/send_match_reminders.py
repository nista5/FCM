#!/usr/bin/env python3
"""
Sends ONE FCM notification per kick-off time, LEAD_SECONDS (default 60s)
before the matches start. All matches starting at the same minute are grouped.

Adapted for API: https://event-master-cg4.pages.dev/master_sports.json
  - top-level key: "matches"
  - start time:    eventInfo.startTime = "DD/MM/YYYY HH:MM:SS AM/PM" (Bangladesh time)
  - teams:         eventInfo.teamA / eventInfo.teamB
  - league:        eventInfo.eventName
  - sport:         Category
  - status:        LIVE / UPCOMING / ENDED
"""
import base64
import json
import os
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests


# ----------------------------------------------------------------- config ---
def env(name, default=""):
    """Env var that treats an EMPTY value (e.g. an unset GitHub secret) as missing."""
    val = (os.environ.get(name) or "").strip()
    return val if val else default


EVENTS_URL = env(
    "EVENTS_URL",
    "https://event-master-cg4.pages.dev/master_sports.json",
)
TOPIC = env("FCM_TOPIC", "match_alerts")
CHANNEL_ID = env("ANDROID_CHANNEL_ID", "match_alerts")
SOURCE_UTC_OFFSET = float(env("SOURCE_UTC_OFFSET_HOURS", "6"))  # Bangladesh time
LEAD_SECONDS = int(env("LEAD_SECONDS", "60"))
LOOKAHEAD_SECONDS = int(env("LOOKAHEAD_SECONDS", "90"))
GRACE_SECONDS = int(env("GRACE_SECONDS", "300"))
TTL_AFTER_START = int(env("FCM_TTL_AFTER_START_SECONDS", "1200"))
SEND_RETRIES = int(env("SEND_RETRIES", "3"))
MAX_LINES = int(env("MAX_LINES", "6"))
DRY_RUN = env("DRY_RUN", "0") == "1"
TEST_PUSH = env("TEST_PUSH", "0") == "1"
STATE_PATH = Path(env("STATE_PATH", "state/sent_notifications.json"))
STATE_KEEP_DAYS = 3

PLACEHOLDER_TEAMS = {"", "tbc", "tbd", "-", "n/a", "unknown"}

SPORT_EMOJI = {
    "football": "⚽", "cricket": "🏏", "baseball": "⚾", "motorsport": "🏁",
    "basketball": "🏀", "tennis": "🎾", "hockey": "🏒", "rugby": "🏉",
    "mma": "🥊", "boxing": "🥊", "volleyball": "🏐", "wwe": "🤼",
    "american football": "🏈",
}

EVENTS_FILE = env("EVENTS_FILE")
LAST_SOURCE_META = {}


def log(msg):
    print(msg, flush=True)


def utcnow():
    """Current UTC time. FAKE_NOW (ISO string) is only for local testing."""
    fake = env("FAKE_NOW")
    if fake:
        return datetime.fromisoformat(fake.replace("Z", "+00:00")).astimezone(timezone.utc)
    return datetime.now(timezone.utc)


# ------------------------------------------------------------ events.json ---
def load_events():
    """Download events.json (with retries + cache-busting) and return a list of dicts."""
    last_exc = None
    data = None
    if EVENTS_FILE:
        data = json.loads(Path(EVENTS_FILE).read_text(encoding="utf-8-sig"))
    for attempt in range(1, 5):
        if data is not None:
            break
        try:
            r = requests.get(
                EVENTS_URL,
                params={"_": int(time.time())},
                headers={"Cache-Control": "no-cache", "User-Agent": "fcm-match-reminders/2.0"},
                timeout=25,
            )
            r.raise_for_status()
            data = json.loads(r.content.decode("utf-8-sig"))
            break
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            log(f"events.json download failed (try {attempt}/4): {exc}")
            time.sleep(2 * attempt)
    if data is None:
        raise RuntimeError(f"Could not load events from {EVENTS_URL}: {last_exc}")

    if isinstance(data, dict):
        LAST_SOURCE_META.update({
            "last_updated": data.get("last_update_time") or data.get("last_updated"),
            "last_updated_iso": data.get("last_updated_iso"),
            "total_events": data.get("total_matches") or data.get("total_events"),
        })
        items = data.get("matches")
        if items is None:
            items = data.get("events")
        if items is None:
            items = list(data.values())
    else:
        items = data
    if isinstance(items, dict):
        items = list(items.values())
    return [e for e in (items or []) if isinstance(e, dict)]


# ------------------------------------------------------------------ state ---
def load_state():
    try:
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(state):
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(STATE_PATH)


def event_id(ev):
    if ev.get("id") not in (None, ""):
        return str(ev["id"])
    info = ev.get("eventInfo") or {}
    return "|".join([
        team(ev, 1), team(ev, 2), league_of(ev),
        str(info.get("startTime") or ev.get("date", "")),
        str(ev.get("time", "")),
    ])


def pending_events(state, key, evs):
    entry = state.get(key)
    if not entry:
        return list(evs)
    if not isinstance(entry, dict) or "ids" not in entry:
        return []
    done = set(entry["ids"])
    return [e for e in evs if event_id(e) not in done]


def mark_sent(state, key, evs, title, now):
    entry = state.get(key)
    if not isinstance(entry, dict) or "ids" not in entry:
        entry = {"ids": [], "batches": 0}
    entry["ids"] = sorted(set(entry["ids"]) | {event_id(e) for e in evs})
    entry["batches"] = int(entry.get("batches", 0)) + 1
    entry["count"] = len(entry["ids"])
    entry["title"] = title
    entry["at"] = now.isoformat(timespec="seconds")
    state[key] = entry


def prune_state(state, now):
    cutoff = (now - timedelta(days=STATE_KEEP_DAYS)).strftime("%Y%m%d%H%M")
    for k in [k for k in state if k < cutoff]:
        del state[k]


# ---------------------------------------------------------------- parsing ---
_DATE_FORMATS = ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d")
_TIME_FORMATS = ("%I:%M:%S %p", "%I:%M %p", "%I:%M%p", "%H:%M:%S", "%H:%M")


def parse_start(ev):
    """'02/01/2027 05:30:00 PM' (Bangladesh time) -> aware UTC datetime."""
    info = ev.get("eventInfo") or {}

    st = str(info.get("startTime") or "").strip()
    st = st.replace("\u202f", " ").replace("\xa0", " ")
    st = re.sub(r"\s+", " ", st).strip().upper()
    if st:
        for df in _DATE_FORMATS:
            for tf in _TIME_FORMATS:
                try:
                    local = datetime.strptime(st, f"{df} {tf}")
                except ValueError:
                    continue
                return (local - timedelta(hours=SOURCE_UTC_OFFSET)).replace(tzinfo=timezone.utc)

    # Fallback for old format
    d = str(ev.get("date") or ev.get("matchDate") or "").strip()
    t = str(ev.get("time") or ev.get("matchTime") or "").replace("\u202f", " ").replace("\xa0", " ")
    t = re.sub(r"\s+", " ", t).strip().upper()
    for df in _DATE_FORMATS:
        for tf in _TIME_FORMATS:
            try:
                local = datetime.strptime(f"{d} {t}", f"{df} {tf}")
            except ValueError:
                continue
            return (local - timedelta(hours=SOURCE_UTC_OFFSET)).replace(tzinfo=timezone.utc)
    return None


def sport_of(ev):
    s = ev.get("sportCategory") or ev.get("Category") or ""
    if not s:
        lg = str(ev.get("league") or "")
        s = lg.split("|", 1)[0] if "|" in lg else ""
    return str(s).strip()


def league_of(ev):
    info = ev.get("eventInfo") or {}
    lg = ev.get("league") or info.get("eventName") or ""
    lg = str(lg)
    return lg.split("|", 1)[1].strip() if "|" in lg else lg.strip()


def team(ev, n):
    info = ev.get("eventInfo") or {}
    if n == 1:
        return str(ev.get("team1") or info.get("teamA") or "").strip()
    return str(ev.get("team2") or info.get("teamB") or "").strip()


def is_versus(ev):
    t1, t2 = team(ev, 1), team(ev, 2)
    if t1.lower() in PLACEHOLDER_TEAMS or t2.lower() in PLACEHOLDER_TEAMS:
        return False
    return t1.lower() != t2.lower()


def is_hot(ev):
    return (
        ev.get("isHot") is True
        or ev.get("is_hot") is True
        or str(ev.get("isHot", "")).lower() in ("true", "yes", "1")
        or str(ev.get("hotMatch", "")).lower() == "yes"
    )


def is_public(ev):
    vis = str(ev.get("visibility") or "public").strip().lower()
    if vis != "public":
        return False
    status = str(ev.get("status") or "").strip().upper()
    if status == "ENDED":
        return False
    return True


def emoji_of(ev):
    return SPORT_EMOJI.get(sport_of(ev).lower(), "🏆")


def sort_key(ev):
    return (not is_hot(ev), league_of(ev), team(ev, 1))


def short_name(name):
    """Creates short 3-letter team code e.g. 'Sydney Thunder' -> 'SYD' or 'Renegades' -> 'REN'."""
    name = name.strip()
    if not name:
        return ""
    if len(name) <= 3:
        return name.upper()
    words = re.findall(r"[A-Za-z0-9]+", name)
    if len(words) >= 2:
        return "".join(w[0].upper() for w in words[:3])
    # Single word: first 3 letters if common, otherwise first 3
    return name[:3].upper()


# ---------------------------------------------------------------- message ---
def build_text(evs, seconds_left):
    evs = sorted(evs, key=sort_key)
    n = len(evs)

    # ম্যাচ শুরুর অবস্থা অনুযায়ী "Live Now" / "Starting Soon"
    if seconds_left <= 0:
        status = "Live Now"
    elif seconds_left <= 45:
        status = "Starting Now"
    else:
        status = "Starting Soon"

    # ১টি ম্যাচ
    if n == 1:
        ev = evs[0]
        t1, t2 = team(ev, 1), team(ev, 2)
        league = league_of(ev)

        if is_versus(ev):
            # টিমের নামের সংক্ষিপ্ত ৩ অক্ষরের রূপ
            s1 = short_name(t1)
            s2 = short_name(t2)
            title = f"{s1} vs {s2} – {status}"
            body = f"{league} live match streaming is now available.\nTap to watch live."
        else:
            # টুর্নামেন্ট/ইভেন্ট (teamA == teamB)
            title = f"{league} – {status}"
            body = "Live match streaming is now available.\nTap to watch live."

        return title, body

    # একাধিক ম্যাচ একই সময়ে
    if seconds_left <= 0:
        title = f"🔴 {n} matches are live now"
    else:
        title = f"⏰ {n} matches starting soon"

    lines = []
    for e in evs[:3]:  # প্রথম ৩টি ম্যাচের নাম
        if is_versus(e):
            lines.append(f"{short_name(team(e, 1))} vs {short_name(team(e, 2))}")
        else:
            lines.append(league_of(e))
    if n > 3:
        lines.append(f"+{n - 3} more matches")

    body = "\n".join(lines) + "\nTap to watch live."
    return title, body


# -------------------------------------------------------------------- FCM ---
def init_firebase():
    import firebase_admin
    from firebase_admin import credentials

    raw = env("FIREBASE_SERVICE_ACCOUNT")
    if not raw:
        raise RuntimeError("Secret FIREBASE_SERVICE_ACCOUNT is empty/missing.")
    if not raw.lstrip().startswith("{"):
        raw = base64.b64decode(raw).decode("utf-8")
    info = json.loads(raw, strict=False)
    if isinstance(info.get("private_key"), str):
        info["private_key"] = info["private_key"].replace("\\n", "\n")
    firebase_admin.initialize_app(credentials.Certificate(info))


def dispatch(message_kwargs, title, body):
    from firebase_admin import messaging

    if DRY_RUN:
        log(f"[DRY RUN] topic={TOPIC}\n  title: {title}\n  body :\n    " + body.replace("\n", "\n    "))
        return "dry-run"

    last_exc = None
    for attempt in range(1, SEND_RETRIES + 1):
        try:
            return messaging.send(messaging.Message(**message_kwargs))
        except Exception as exc:
            last_exc = exc
            log(f"  FCM send failed (try {attempt}/{SEND_RETRIES}): {exc}")
            if attempt < SEND_RETRIES:
                time.sleep(2 * attempt)
    raise last_exc


def send_fcm(title, body, evs, start, seconds_left, batch=0):
    from firebase_admin import messaging

    ids = [str(e.get("id", "")) for e in evs if e.get("id")]
    ttl = timedelta(seconds=max(600, int(seconds_left) + TTL_AFTER_START))
    key = start.strftime("%Y%m%d%H%M")
    tag = f"match_{key}" if batch == 0 else f"match_{key}_{batch}"

    kwargs = dict(
        topic=TOPIC,
        notification=messaging.Notification(title=title, body=body),
        data={
            "type": "match_reminder",
            "title": title,
            "body": body,
            "open_destination": "live",  # অ্যাপে ক্লিক করলে "live" ডেস্টিনেশনে যাবে
            "start_time_utc": start.isoformat(),
            "match_count": str(len(evs)),
            "match_ids": ",".join(ids),
            "first_match_id": ids[0] if ids else "",
        },
        android=messaging.AndroidConfig(
            priority="high",
            ttl=ttl,
            notification=messaging.AndroidNotification(
                channel_id=CHANNEL_ID,
                tag=tag,
                sound="default",
                default_vibrate_timings=True,
                priority="high",
                visibility="public",
            ),
        ),
        apns=messaging.APNSConfig(
            headers={
                "apns-priority": "10",
                "apns-expiration": str(int(time.time() + ttl.total_seconds())),
            },
            payload=messaging.APNSPayload(
                aps=messaging.Aps(sound="default", thread_id="match_reminder")
            ),
        ),
    )
    return dispatch(kwargs, title, body)


def send_test():
    from firebase_admin import messaging

    title = "REN vs SIX – Live Now"
    body = "Big Bash League live match streaming is now available.\nTap to watch live."
    kwargs = dict(
        topic=TOPIC,
        notification=messaging.Notification(title=title, body=body),
        data={
            "type": "test",
            "title": title,
            "body": body,
            "open_destination": "live",
        },
        android=messaging.AndroidConfig(
            priority="high",
            notification=messaging.AndroidNotification(channel_id=CHANNEL_ID, sound="default"),
        ),
    )
    return dispatch(kwargs, title, body)


# ------------------------------------------------------------------- main ---
def group_events(events, earliest=None):
    groups = defaultdict(list)
    skipped = 0
    for ev in events:
        if not is_public(ev):
            continue
        start = parse_start(ev)
        if not start:
            skipped += 1
            continue
        if earliest is None or start >= earliest:
            groups[start].append(ev)
    if skipped:
        log(f"Warning: {skipped} event(s) skipped (unreadable date/time)")
    return groups


def main():
    if TEST_PUSH:
        log(f"Sending TEST notification to topic '{TOPIC}'")
        if not DRY_RUN:
            init_firebase()
        log(f"test -> {send_test()}")
        return 0

    now = utcnow()
    events = load_events()
    log(f"Loaded {len(events)} events from {EVENTS_FILE or EVENTS_URL}")

    state = load_state()
    prune_state(state, now)

    earliest = now - timedelta(seconds=GRACE_SECONDS)
    due = []
    for start, evs in group_events(events, earliest).items():
        key = start.strftime("%Y%m%d%H%M")
        todo = pending_events(state, key, evs)
        if not todo:
            continue
        send_at = start - timedelta(seconds=LEAD_SECONDS)
        if send_at > now + timedelta(seconds=LOOKAHEAD_SECONDS):
            continue
        due.append((send_at, start, todo))
    due.sort(key=lambda x: x[0])

    if not due:
        log("Nothing due in this window.")
        if not DRY_RUN:
            save_state(state)
        return 0

    if not DRY_RUN:
        init_firebase()

    failures = 0
    for send_at, start, evs in due:
        key = start.strftime("%Y%m%d%H%M")

        wait = (send_at - utcnow()).total_seconds()
        if wait > 0 and not env("FAKE_NOW"):
            log(f"[{key}] waiting {wait:.0f}s ({len(evs)} match(es))")
            time.sleep(wait)

        seconds_left = (start - utcnow()).total_seconds()

        if seconds_left <= -GRACE_SECONDS:
            log(f"[{key}] older than grace window, skipping")
            continue
        if seconds_left < 0:
            log(f"[{key}] run was late by {abs(seconds_left):.0f}s -> sending catch-up")

        batch = int((state.get(key) or {}).get("batches", 0)) if isinstance(state.get(key), dict) else 0
        title, body = build_text(evs, seconds_left)
        try:
            msg_id = send_fcm(title, body, evs, start, seconds_left, batch)
            log(f"[{key}] sent: {title} -> {msg_id}")
            if not DRY_RUN:
                mark_sent(state, key, evs, title, utcnow())
                save_state(state)
        except Exception as exc:
            failures += 1
            log(f"[{key}] FAILED after retries: {exc}")

    if not DRY_RUN:
        save_state(state)
    return 1 if failures else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as exc:
        log(f"ERROR: {exc}")
        sys.exit(1)
