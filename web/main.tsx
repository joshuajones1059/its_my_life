import { PrivateAtlas } from "./PrivateAtlas";
import { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { Activity, ChevronLeft, ChevronRight, Moon, Sun } from "lucide-react";
import { Dashboard } from "./components/Dashboard";
import { Button } from "./components/ui/button";
import { fetchDashboard } from "./api";
import { dateLabel, fullDate, localViewingDate, shiftDate } from "./format";
import type { Dashboard as Data, Unit } from "./types";
import "./tailwind.css";
import "./styles.css";

type Theme = "dark" | "light";
type Section = "main" | "intervals" | "coverage";
const sections: ReadonlyArray<[Section, string]> = [["main", "Overview"], ["intervals", "Intervals"], ["coverage", "Data quality"]];

function initialTheme(): Theme {
  try {
    return localStorage.getItem("pulse-theme") === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

function currentSection(): Section {
  const name = window.location.hash.slice(1);
  return name === "intervals" || name === "coverage" ? name : "main";
}

function App() {
  const [theme, setTheme] = useState<Theme>(initialTheme);
  const [section, setSection] = useState<Section>(currentSection);
  const [requested, setRequested] = useState("");
  const [revision, setRevision] = useState(0);
  const [data, setData] = useState<Data>();
  const [loading, setLoading] = useState(true);
  const [failed, setFailed] = useState(false);
  const [unit, setUnit] = useState<Unit>("energy");
  const [announcement, announce] = useState("");
  const initialAnchor = useRef(currentSection());
  const portable = Boolean(window.__PULSE_EMBEDDED__);
  const nextTheme = theme === "dark" ? "light" : "dark";

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try { localStorage.setItem("pulse-theme", theme); } catch { /* Theme remains usable when storage is unavailable. */ }
  }, [theme]);

  useEffect(() => {
    const sync = () => setSection(currentSection());
    window.addEventListener("hashchange", sync);
    return () => window.removeEventListener("hashchange", sync);
  }, []);

  useEffect(() => {
    if (!data || loading || failed || initialAnchor.current === "main") return;
    document.getElementById(initialAnchor.current)?.scrollIntoView();
    initialAnchor.current = "main";
  }, [data, loading, failed]);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setFailed(false);
    announce("Loading electricity readings…");
    void fetchDashboard(requested, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      setData(result);
      setLoading(false);
      announce("Viewing date " + fullDate(result.viewingDate) + ".");
    }).catch(() => {
      if (controller.signal.aborted) return;
      setFailed(true);
      setLoading(false);
      announce("");
    });
    return () => controller.abort();
  }, [requested, revision]);

  useEffect(() => {
    if (!data || data.viewingDate !== data.latestView) return;
    let previous = localViewingDate();
    function refreshAtMidnight() {
      const current = localViewingDate();
      if (current !== previous) {
        setRequested("");
        setRevision(value => value + 1);
        previous = current;
      }
    }
    const timer = window.setInterval(refreshAtMidnight, 30000);
    document.addEventListener("visibilitychange", refreshAtMidnight);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", refreshAtMidnight);
    };
  }, [data]);

  function navigate(view: string) {
    setRequested(view);
    setRevision(value => value + 1);
  }

  function step(amount: number) {
    if (!data) return;
    const candidate = shiftDate(data.viewingDate, amount);
    const clamped = [data.oldestView, candidate, data.latestView].sort()[1]!;
    navigate(clamped === data.latestView ? "" : clamped);
  }

  return <>
    <a className="skip" href="#main">Skip to dashboard</a>
    <header className="top"><div className="top-inner">
      <a className="brand" href="#main" aria-label="Pulse Atlas home">
        <span className="brand-icon"><Activity aria-hidden="true" size={24} /></span>
        <span><strong>Pulse Atlas</strong><small>its_my_life</small></span>
      </a>
      <nav aria-label="Dashboard sections">
        {sections.map(([id, label]) => <a key={id} href={"#" + id} aria-current={section === id ? "location" : undefined}>{label}</a>)}
      </nav>
      <Button id="theme" size="icon" aria-label={"Switch to " + nextTheme + " theme"} title="Switch theme" onClick={() => setTheme(nextTheme)}>
        {theme === "dark" ? <Sun aria-hidden="true" /> : <Moon aria-hidden="true" />}
      </Button>
    </div></header>
    <main id="main" className="shell" tabIndex={-1}>
      <section className="mast" aria-labelledby="title">
        <div>
          <p className="eyebrow"><span className="pilot" /> SYNTHETIC DATA</p>
          <h1 id="title">Electricity overview</h1>
          <p className="subhead">Explore your household’s daily usage and 15-minute patterns.</p>
        </div>
        <div className="date-area">
          <label htmlFor="view-date">Viewing date <span>· Eastern time</span></label>
          <div className="date-controls">
            <Button id="prev" size="icon" aria-label="Earlier week" onClick={() => step(-7)} disabled={!data || loading || data.viewingDate === data.oldestView}><ChevronLeft aria-hidden="true" /></Button>
            <input id="view-date" type="date" aria-describedby={portable ? "portable-date" : undefined}
              value={data?.viewingDate ?? ""} min={data?.oldestView} max={data?.latestView} disabled={!data || loading}
              onChange={event => {
                if (event.currentTarget.value && event.currentTarget.validity.valid) navigate(event.currentTarget.value);
              }} />
            <Button id="next" size="icon" aria-label="Later week" onClick={() => step(7)} disabled={!data || loading || data.viewingDate === data.latestView}><ChevronRight aria-hidden="true" /></Button>
            <Button id="latest" onClick={() => navigate("")} disabled={!data || loading || data.viewingDate === data.latestView}>Latest</Button>
          </div>
          {portable && <small id="portable-date" className="portable-date">Offline demo{data ? " · available through " + dateLabel(data.latestView) : ""}</small>}
        </div>
      </section>
      <p className="sr-only" role="status">{announcement}</p>
      <div aria-busy={loading}>
        {loading && <p className="state">Loading electricity readings…</p>}
        {failed && <div className="state error" role="alert">
          <strong>Electricity readings couldn’t load.</strong>
          <p>{portable ? "Reopen the offline preview, or try again." : "Check that the local preview is running, then try again."}</p>
          <Button onClick={() => navigate(requested)}>Try again</Button>
        </div>}
        {data && !loading && !failed && <Dashboard key={data.viewingDate} data={data} unit={unit} onUnit={setUnit}
          onDay={day => announce(fullDate(day) + " selected.")} />}
      </div>
      <footer><span>Pulse Atlas · Electricity</span><span>15-minute intervals · America/New_York</span></footer>
    </main>
  </>;
}

createRoot(document.getElementById("root")!).render(window.location.pathname === "/cloud-private" ? <PrivateAtlas cloud /> : window.location.pathname === "/private" ? <PrivateAtlas /> : <App />);
