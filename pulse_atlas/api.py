"""Loopback FastAPI app serving the Vite build and synthetic data."""

from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from pathlib import Path
import sqlite3

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .analysis import dashboard
from .calendar import DAY, viewing_date
from .source import SyntheticStore

ROOT = Path(__file__).resolve().parent.parent


def create_app(*, database=ROOT / ".local" / "synthetic.sqlite3",
               clock=lambda: datetime.now(UTC), web_root=ROOT / "dist"):
    @asynccontextmanager
    async def lifespan(application):
        application.state.demo = SyntheticStore(database)
        yield

    app = FastAPI(title="Pulse Atlas · Synthetic API", lifespan=lifespan)

    @app.get("/api/v1/dashboard")
    def read_dashboard(request: Request, view: str | None = Query(default=None)):
        latest = viewing_date(clock())
        oldest = latest - 55 * DAY
        try:
            selected = latest if view is None else date.fromisoformat(view)
            if view is not None and view != selected.isoformat():
                raise ValueError
            if not oldest <= selected <= latest:
                raise ValueError
        except ValueError:
            raise HTTPException(400, "Choose a viewing date within the last 56 days.") from None

        try:
            readings = request.app.state.demo.read(selected - 45 * DAY, selected - 4 * DAY)
        except (OSError, sqlite3.Error):
            raise HTTPException(503, "The synthetic readings could not be loaded.") from None
        return {**dashboard(selected, readings), "latestView": latest.isoformat(), "oldestView": oldest.isoformat()}

    if (web_root / "index.html").is_file():
        @app.get("/", include_in_schema=False)
        def preview():
            return FileResponse(web_root / "index.html")

        app.mount("/assets", StaticFiles(directory=web_root / "assets"), name="assets")

    return app


app = create_app()
