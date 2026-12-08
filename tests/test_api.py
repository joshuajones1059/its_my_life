from datetime import UTC, datetime

from fastapi.testclient import TestClient

from pulse_atlas.api import create_app


def test_latest_and_navigated_dates(tmp_path):
    instant = datetime(2026, 11, 29, 4, 30, tzinfo=UTC)
    app = create_app(database=tmp_path / "test.sqlite3", clock=lambda: instant, web_root=tmp_path)
    with TestClient(app) as client:
        response = client.get("/api/v1/dashboard")
        assert response.status_code == 200
        model = response.json()
        assert (model["source"], model["version"]) == ("synthetic", 1)
        assert model["latestView"] == "2026-11-28"
        assert model["recent"]["end"] == "2026-11-24"
        assert model["prior"]["end"] == "2026-11-17"
        assert len(model["days"]) == 7
        assert any(slot["wh"] is None for pair in model["days"] for slot in pair["recent"]["slots"])
        assert "account_number" not in response.text
        navigated = client.get("/api/v1/dashboard", params={"view": "2026-11-21"}).json()
        assert navigated["recent"]["end"] == "2026-11-17"
        assert navigated["latestView"] == "2026-11-28"
        for invalid in ("", "1900-01-01", "20261128", "2026-11-29"):
            assert client.get("/api/v1/dashboard", params={"view": invalid}).status_code == 400
        assert client.post("/api/v1/dashboard").status_code == 405
