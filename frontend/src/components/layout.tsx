import { NavLink, Outlet, useLocation } from "react-router-dom";
import { Activity, BarChart3, CalendarDays, CalendarRange, Database, Gauge, House,
  Layers3, LayoutDashboard, Radio, Zap } from "lucide-react";
import { useApi, type Source } from "../api";

const links = [
  { path: "/", label: "Overview", icon: LayoutDashboard },
  { path: "/daily", label: "Daily Consumption", icon: CalendarDays },
  { path: "/monthly", label: "Monthly Consumption", icon: CalendarRange },
  { path: "/tariffs", label: "Tariff Analysis", icon: BarChart3 },
  { path: "/peaks", label: "Peak Analysis", icon: Activity },
  { path: "/households", label: "Household Analysis", icon: House },
];

export function Layout({ source, setSource }: { source: Source; setSource: (source: Source) => void }) {
  const location = useLocation();
  const current = links.find(l => l.path === location.pathname)?.label || "Overview";
  const health = useApi<{ status: string }>("/health");
  return <div className="app-shell">
    <aside className="sidebar">
      <div className="brand">
        <div className="brand-mark"><Zap size={24} fill="currentColor" strokeWidth={2.3}/></div>
        <div><div className="brand-name">Smart Energy</div><div className="brand-sub">Analytics workspace</div></div>
      </div>
      <div className="side-label">WORKSPACE</div>
      <nav aria-label="Dashboard pages" className="side-nav">{links.map(({ path, label, icon: Icon }) =>
        <NavLink key={path} to={path} end={path === "/"} className={({ isActive }) => isActive ? "nav-item active" : "nav-item"}>
          <Icon size={19} strokeWidth={1.8}/><span>{label}</span>
        </NavLink>
      )}</nav>
      <div className="side-bottom">
        <div className="side-card">
          <div className="side-card-title"><Layers3 size={17}/> Gold lakehouse</div>
          <p>Curated consumption datasets</p>
          <div className="side-wave" aria-hidden="true"><svg viewBox="0 0 210 45" preserveAspectRatio="none">
            <path d="M0 35 C25 35 30 10 55 17 S92 43 118 20 S155 6 178 15 S196 10 210 4"/>
            <path d="M0 42 C25 42 35 21 57 27 S94 48 120 29 S155 15 180 23 S200 17 210 13"/>
            <path d="M0 29 C22 28 29 4 54 10 S90 35 116 13 S153 0 178 8 S198 3 210 0"/>
          </svg></div>
        </div>
        <div className="connection"><span className={`status-dot ${health.data?.status === "ok" ? "online" : ""}`}/>
          {health.loading ? "Checking API" : health.data?.status === "ok" ? "API connected" : "API unavailable"}</div>
      </div>
    </aside>
    <div className="workspace">
      <header className="topbar">
        <div className="breadcrumb"><Gauge size={18}/><span>Analytics</span><span className="crumb-divider">/</span><strong>{current}</strong></div>
        <div className="mobile-brand"><Zap size={18} fill="currentColor"/> Smart Energy</div>
        <div className="source-control" aria-label="Dataset source">
          <span className="source-label">Source</span>
          <div className="segmented">
            <button className={source === "batch" ? "selected" : ""} aria-pressed={source === "batch"} onClick={() => setSource("batch")}><Database size={15}/> Batch</button>
            <button className={source === "stream" ? "selected" : ""} aria-pressed={source === "stream"} onClick={() => setSource("stream")}><Radio size={15}/> Stream</button>
          </div>
        </div>
      </header>
      <nav className="mobile-nav" aria-label="Mobile dashboard pages">{links.map(({ path, label }) =>
        <NavLink key={path} to={path} end={path === "/"}>{label}</NavLink>)}</nav>
      <main className="content">
        {source === "stream" && <div className="replay-banner"><Radio size={17}/><span><strong>Historical replay</strong> · Stream is REPLAY_SIMULATION, not live meter data.</span></div>}
        <Outlet/>
      </main>
      <footer className="footer"><span>Smart Energy · Analytics</span><span>Gold layer · Read only</span></footer>
    </div>
  </div>;
}

export function PageHeading({ index, title, description, aside }: {
  index: string; title: string; description: string; aside?: React.ReactNode;
}) {
  return <div className="page-heading">
    <div><div className="eyebrow"><span className="eyebrow-line"/> ENERGY ANALYTICS <span className="eyebrow-index">/ {index}</span></div>
      <h1>{title}</h1><p>{description}</p></div>{aside}
  </div>;
}
