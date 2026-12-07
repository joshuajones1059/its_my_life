# its_my_life

Pulse Atlas is the first module of its_my_life. It is a personal electricity dashboard for exploring 15-minute meter data, coverage, same-time comparisons and private memory pins.

## Develop with synthetic data

Use Python 3.13 and Node 26.

```bash
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
npm ci
npm run build
.venv/bin/python -m uvicorn pulse_atlas.api:app --host 127.0.0.1 --port 4173
```

Open http://127.0.0.1:4173 for the synthetic dashboard. On Windows, use `.venv\Scripts\python.exe` for the virtual environment. For frontend development, run the synthetic API on port 8000 and run `npm run dev` separately.

## Run the private development dashboard

On Linux, the same build serves the private React view at `/private` through a separate FastAPI app:

```bash
PULSE_EXPORT=/absolute/path/to/usage_history.csv ./run-private.sh
```

The launcher prompts for a dashboard password and binds to 127.0.0.1:4173 by default. The collector CSV is opened read-only. Local pin storage and the persistent key used to generate opaque meter IDs live in a separate private directory. Set `PULSE_STATE`, `PULSE_PYTHON` or `PULSE_PORT` to override local defaults. Keep collector exports, pins, private state and credentials outside Git. You can supply known DST-gap instants through `PULSE_KNOWN_DST_GAPS` as comma-separated UTC timestamps with offsets.

Increment 1.2 includes a polar clock, diary, source freshness, measured coverage, same-time prior-week comparison and editable interval pins. Marked limitations include dedicated fall-back tracks, a full accessibility audit, the settled rolling comparison, full pin metadata, and validated rates. Secure remote access is a separate milestone. GitHub Actions runs tests only.

## Verify and review changes

Run `.venv/bin/python -m pytest -q`, `npm test` and `npm run build`. Install Playwright Chromium with `npx playwright install chromium` and run `npm run test:browser` with the synthetic API active. Run `npm run test:browser:private` for the private view. It starts the actual private API on loopback with a synthetic CSV and a temporary SQLite pin database. Set `PULSE_PYTHON` if the project Python is outside your active environment. The private view also has an offline synthetic smoke test:

```bash
chrome=$(node --input-type=module -e 'import { chromium } from "playwright"; console.log(chromium.executablePath())')
node tests/browser-smoke.cjs dist "$chrome"
```

Use branches and pull requests for changes. Review the diff and the CI result on its latest commit before merging. The maintainer makes the merge decision. Collector changes go through the collector repository.

## Source layout

- `web/` contains the synthetic dashboard and private dashboard.
- `pulse_atlas/api.py` serves the synthetic dashboard and its API.
- `pulse_atlas/private_api.py` serves the personal dashboard. Its read-only adapter validates the collector export before using a new revision.
- `pulse_atlas/engine.py` calculates the private day model. Local days count elapsed UTC quarters between New York midnights, with separate offsets on repeated hours.
- `pulse_atlas/snapshot_audit.py` is a local read-only audit for a closed SQLite backup. Keep the backup and its output private.
- `scripts/portable.py` builds a standalone synthetic preview after `npm run build`.
