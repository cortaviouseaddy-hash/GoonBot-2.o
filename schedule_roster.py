"""Pure functions for /schedule only. Existing /event and /list keep their semantics."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def is_schedule(data):
    return bool(data and "reserved_sherpas" in data and data.get("format") != "user_event" and data.get("type") != "sherpa_only")


def utc_now():
    return int(datetime.now(timezone.utc).timestamp())


def parse_schedule_time(text, tz_name, *, now=None):
    """MM-DD HH:MM or explicit YYYY-MM-DD HH:MM; no past or ambiguous DST time."""
    try:
        tz = ZoneInfo(tz_name)
        current = now.astimezone(tz) if now else datetime.now(tz)
        date, time = text.strip().split()
        if len(date) == 5:
            year = current.year
            # Explicitly support scheduling January in December across New Year.
            if current.month == 12 and date.startswith("01-"):
                year += 1
            date = f"{year}-{date}"
        naive = datetime.strptime(f"{date} {time}", "%Y-%m-%d %H:%M")
        dt = naive.replace(tzinfo=tz, fold=0)
        # Reject both nonexistent and ambiguous local clock times.
        if dt.utcoffset() != naive.replace(tzinfo=tz, fold=1).utcoffset():
            return None
        if dt.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None) != naive:
            return None
        ts = int(dt.timestamp())
        return ts if ts > int(current.timestamp()) else None
    except (ValueError, TypeError, AttributeError, ZoneInfoNotFoundError):
        return None


def unique(values):
    return list(dict.fromkeys(int(x) for x in values))


def rank(data, uid):
    candidates = unique(data.get("candidates") or [])
    try:
        return candidates.index(int(uid))
    except ValueError:
        return len(candidates)


def ordered(data, values):
    # stable sort: equal-ranked, non-queued members retain their signup order.
    return sorted(unique(values), key=lambda uid: rank(data, uid))


def leader(data):
    return int(data.get("sherpa_leader_id") or data.get("promoter_id") or 0)


def normalize(data):
    lead = leader(data)
    s = set(unique(data.get("sherpas") or []))
    if lead:
        s.add(lead)
    sb = [u for u in unique(data.get("sherpa_backup") or []) if u not in s]
    p = [u for u in ordered(data, data.get("players") or []) if u not in s and u not in sb]
    b = [u for u in ordered(data, data.get("backups") or []) if u not in s and u not in sb and u not in p]
    data.update(sherpas=s, sherpa_backup=sb, players=p, backups=b,
                locked_players=set(data.get("locked_players") or []) & set(p))


def where(data, uid):
    return next((key for key in ("sherpas", "sherpa_backup", "players", "backups") if uid in (data.get(key) or [])), None)


def player_slots(data):
    return max(0, int(data["capacity"]) - int(data["reserved_sherpas"]))


def fill_players(data):
    normalize(data)
    moved = []
    while len(data["players"]) < player_slots(data) and data["backups"]:
        user = data["backups"].pop(0)
        data["players"].append(user)
        moved.append(user)
    data["players"] = ordered(data, data["players"])
    return moved


def add_player(data, uid, *, wants_player=True, now=None):
    """Return (placement, promoted, bumped). No duplicate, no full-roster bump at T-2h."""
    uid = int(uid)
    normalize(data)
    existing = where(data, uid)
    if existing and existing != "backups":
        return existing, [], []
    if not existing:
        data["backups"].append(uid)
    data["backups"] = ordered(data, data["backups"])
    if not wants_player:
        return "backups", [], []
    moved = fill_players(data)
    bumped = []
    cutoff = int(data.get("start_ts") or 0) - 7200
    now = utc_now() if now is None else now
    # Only move a player before the cutoff, always choosing the best ranked
    # waiting candidate and the worst-ranked unlocked participant.
    if now < cutoff and data["backups"] and len(data["players"]) == player_slots(data):
        waiting = data["backups"][0]
        bumpable = [u for u in data["players"] if u not in data["locked_players"]]
        worst = max(bumpable, key=lambda u: (rank(data, u), data["players"].index(u))) if bumpable else None
        if worst is not None and rank(data, waiting) < rank(data, worst):
            data["players"].remove(worst)
            data["backups"].remove(waiting)
            data["players"].append(waiting)
            data["backups"].append(worst)
            bumped.append(worst)
            moved.append(waiting)
    normalize(data)
    return where(data, uid), moved, bumped


def remove_player(data, uid):
    normalize(data)
    removed = where(data, uid)
    if removed not in ("players", "backups"):
        return False, []
    data[removed].remove(uid)
    data["locked_players"].discard(uid)
    return True, fill_players(data) if removed == "players" else []


def claim_sherpa(data, uid, *, wants_slot=True):
    normalize(data)
    if where(data, uid):
        return False, where(data, uid)
    if wants_slot and len(data["sherpas"]) < int(data["reserved_sherpas"]):
        data["sherpas"].add(uid)
        return True, "sherpas"
    data["sherpa_backup"].append(uid)
    return True, "sherpa_backup"


def remove_sherpa(data, uid):
    normalize(data)
    if uid == leader(data):
        return False, []
    previous = where(data, uid)
    if previous == "sherpa_backup":
        data["sherpa_backup"].remove(uid)
        return True, []
    if previous != "sherpas":
        return False, []
    data["sherpas"].discard(uid)
    moved = []
    while len(data["sherpas"]) < int(data["reserved_sherpas"]) and data["sherpa_backup"]:
        nxt = data["sherpa_backup"].pop(0)
        data["sherpas"].add(nxt)
        moved.append(nxt)
    return True, moved


def due_reminder(data, now):
    """Send only the nearest relevant reminder; never send stale bursts."""
    start = int(data.get("start_ts") or 0)
    if not start or data.get("cancelled") or now < start - 7200:
        return None
    if now > start + 600:
        data.update(r_2h=True, r_30m=True, r_0m=True)
        return None
    if now >= start:
        data.update(r_2h=True, r_30m=True)
        key, label = "r_0m", "start"
    elif now >= start - 1800:
        data["r_2h"] = True
        key, label = "r_30m", "30m"
    else:
        key, label = "r_2h", "2h"
    if data.get(key):
        return None
    data[key] = True
    return label
