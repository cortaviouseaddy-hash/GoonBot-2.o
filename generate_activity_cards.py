"""Regenerate compact original cards for preset activities without a local screenshot."""
import json
from pathlib import Path
from activity_media import CARD_DIR, find_activity_image, make_activity_card


def main():
    source = Path(__file__).resolve().parent / "activities.json"
    presets = json.loads(source.read_text())
    CARD_DIR.mkdir(parents=True, exist_ok=True)
    for category, activities in presets.items():
        for activity in activities:
            if find_activity_image(activity) is None:
                name, image = make_activity_card(activity, category)
                (CARD_DIR / name).write_bytes(image)
                print(f"{name}: {activity} ({len(image):,} bytes)")


if __name__ == "__main__":
    main()
