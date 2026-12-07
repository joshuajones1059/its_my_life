"""Bundle the Vite output and a bounded synthetic history into one HTML file."""

from argparse import ArgumentParser
from base64 import b64encode
from datetime import UTC, date, datetime
from gzip import compress
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from pulse_atlas.analysis import dashboard
from pulse_atlas.calendar import DAY, viewing_date
from pulse_atlas.source import SyntheticStore


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--today", type=date.fromisoformat, default=viewing_date(datetime.now(UTC)))
    args = parser.parse_args()
    today = args.today
    start, end = today - 55 * DAY, today + 30 * DAY
    with TemporaryDirectory() as directory:
        readings = SyntheticStore(Path(directory) / "demo.sqlite3").read(start - 45 * DAY, end - 4 * DAY)
    payload = {}
    for index in range((end - start).days + 1):
        view = start + index * DAY
        payload[view.isoformat()] = dashboard(view, readings)
    blob = b64encode(compress(json.dumps(payload, separators=(",", ":")).encode(), mtime=0)).decode()

    root = Path("dist")
    html = (root / "index.html").read_text(encoding="utf-8")
    css = re.search(r'<link rel="stylesheet"[^>]+href="/([^"]+)">', html)
    js = re.search(r'<script type="module"[^>]+src="/([^"]+)"></script>', html)
    if css is None or js is None:
        raise ValueError("Expected one Vite CSS and JS bundle. Run npm run build first.")
    styles = (root / css[1]).read_text(encoding="utf-8")
    script = (root / js[1]).read_text(encoding="utf-8")
    script = re.sub(r"</script", r"<\\/script", script, flags=re.IGNORECASE)
    # Preserve third-party license comments in the inlined bundle.
    html = html.replace(css[0], f"<style>{styles}</style>").replace(
        js[0], f'<script>window.__PULSE_EMBEDDED__="{blob}";</script><script type="module">{script}</script>',
    )
    args.output.write_text(html, encoding="utf-8")
    print(f"Portable preview generated ({args.output.stat().st_size:,} bytes).")


if __name__ == "__main__":
    main()
