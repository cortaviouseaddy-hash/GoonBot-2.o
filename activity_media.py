"""Activity artwork for Discord. Use exact local assets, not ambiguous fuzzy matches.

Assets missing from the repository get clearly labeled original activity cards,
not a screenshot from a different activity. No network calls or API keys.
"""
import hashlib
import io
import json
import random
import re
import unicodedata
from functools import lru_cache
from pathlib import Path
from typing import Optional

ASSETS_DIR = Path(__file__).resolve().parent / "assets"
CARD_DIR = ASSETS_DIR / "activity_cards"
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
CARD_PREFIX = "goonbot-activity-"


def artwork_key(text: str) -> str:
    # Apostrophes and separators in emoji-decorated names or filenames must match.
    normalized = unicodedata.normalize("NFKD", str(text or "")).lower()
    normalized = normalized.replace("'", "").replace("’", "")
    return " ".join(re.findall(r"[a-z0-9]+", normalized))


def find_activity_image(activity: str, encounter: Optional[str] = None) -> Optional[Path]:
    key = artwork_key(activity)
    if not key:
        return None
    aliases = {
        "ghost of the deep": "ghosts of the deep",
        "sunder doctrine": "sundered doctrine",
        "vesper host": "vespers host",
    }
    key = aliases.get(key, key)
    files = sorted(
        (p for p in ASSETS_DIR.rglob("*") if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS and not p.is_relative_to(CARD_DIR)),
        key=lambda p: str(p).lower(),
    )
    encounter_key = artwork_key(encounter or "")
    if encounter_key and encounter_key != key:
        # A generic encounter word (e.g. "root") must not accidentally pick unrelated raid art.
        for path in files:
            stem = artwork_key(path.stem)
            parent_keys = {artwork_key(p) for p in path.relative_to(ASSETS_DIR).parts[:-1]}
            if stem == f"{key} {encounter_key}" or (stem == encounter_key and key in parent_keys):
                return path
    return next((p for p in files if artwork_key(p.stem) == key), None)


def is_managed_activity_attachment(filename: str) -> bool:
    name = str(filename or "")
    if name.startswith(CARD_PREFIX):
        return True
    return any(p.name == name for p in ASSETS_DIR.rglob("*") if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS)


def _card_title(activity: str) -> str:
    return " ".join(re.sub(r"[^A-Za-z0-9'’:/ .-]+", " ", activity or "").split()) or "Activity"


def activity_card_filename(activity: str, category: str) -> str:
    digest = hashlib.sha256(f"{category}:{_card_title(activity)}".encode()).hexdigest()
    return f"{CARD_PREFIX}{digest[:12]}.png"


def _canonical_preset_key(activity: str) -> str:
    key = artwork_key(activity)
    return {
        "ghosts of the deep": "ghost of the deep",
        "sundered doctrine": "sunder doctrine",
        "vespers host": "vesper host",
    }.get(key, key)


@lru_cache(maxsize=1)
def _preset_card_index() -> dict[str, list[tuple[str, str]]]:
    """Match legacy/emoji-free queue keys to the checked-in preset asset."""
    index = {}
    try:
        presets = json.loads((ASSETS_DIR.parent / "activities.json").read_text(encoding="utf-8"))
        for category, activities in presets.items():
            for activity in activities:
                index.setdefault(_canonical_preset_key(activity), []).append((activity, category))
    except (OSError, ValueError, AttributeError, TypeError):
        pass
    return index


def find_bundled_activity_card(activity: str, category: str) -> Optional[Path]:
    """Use pre-rendered cards for stock presets, without runtime font rendering."""
    matches = _preset_card_index().get(_canonical_preset_key(activity), [])
    preferred = [item for item in matches if item[1] == category] or matches
    if len(preferred) == 1:
        activity, category = preferred[0]
    path = CARD_DIR / activity_card_filename(activity, category)
    return path if path.is_file() else None


@lru_cache(maxsize=64)
def make_activity_card(activity: str, category: str) -> tuple[str, bytes]:
    """An original branded fallback for additional/custom activities."""
    from PIL import Image, ImageDraw, ImageFont
    title = _card_title(activity)
    category_label = {"raids": "RAID", "dungeons": "DUNGEON", "exotic_activities": "EXOTIC MISSION"}.get(category, "ACTIVITY")
    accent = {"raids": (241, 198, 89), "dungeons": (172, 132, 247), "exotic_activities": (100, 222, 226)}.get(category, (180, 160, 255))
    digest = hashlib.sha256(f"{category}:{title}".encode()).hexdigest()
    rng = random.Random(int(digest[:12], 16))
    image = Image.new("RGB", (800, 450), (15, 11, 28))
    draw = ImageDraw.Draw(image)
    # Soft starfield, orbit rings and gold/purple accents: original, not game imagery.
    for x in range(800):
        shade = int(12 * (x / 800))
        draw.line((x, 0, x, 450), fill=(15 + shade, 11 + shade // 2, 28 + shade * 2))
    for _ in range(130):
        x, y = rng.randrange(800), rng.randrange(450)
        shade = rng.randrange(85, 180)
        r = 1 if rng.random() < .09 else 0
        draw.ellipse((x-r, y-r, x+r, y+r), fill=(shade, shade, min(255, shade+28)))
    draw.ellipse((530, 70, 880, 420), outline=(85, 63, 125), width=2)
    draw.ellipse((490, 30, 920, 460), outline=(53, 45, 85), width=1)
    draw.rounded_rectangle((32, 32, 768, 418), radius=20, outline=accent, width=2)
    draw.rounded_rectangle((62, 62, 738, 388), radius=14, fill=(17, 13, 34))
    small = ImageFont.load_default(size=22)
    badge = ImageFont.load_default(size=26)
    draw.text((84, 84), f"GOONBOT  /  {category_label}", fill=accent, font=badge)
    draw.line((84, 132, 716, 132), fill=accent, width=2)
    max_width = 624
    size = 62
    while size >= 30:
        font = ImageFont.load_default(size=size)
        lines, line = [], ""
        for word in title.split():
            candidate = (line + " " + word).strip()
            if line and draw.textlength(candidate, font=font) > max_width:
                lines.append(line)
                line = word
            else:
                line = candidate
        if line:
            lines.append(line)
        if len(lines) <= 3 and max(draw.textlength(s, font=font) for s in lines) <= max_width:
            break
        size -= 4
    draw.multiline_text((84, 170), "\n".join(lines[:3]), font=font, fill=(255, 252, 255), spacing=5)
    draw.text((84, 354), "ACTIVITY CARD - NOT A GAME SCREENSHOT", fill=(172, 166, 197), font=small)
    output = io.BytesIO()
    image.save(output, format="PNG", optimize=True)
    return activity_card_filename(activity, category), output.getvalue()
