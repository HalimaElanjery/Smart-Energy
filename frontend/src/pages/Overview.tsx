import { useState } from "react";
import { CalendarDays, ChartNoAxesCombined, ChevronRight, Database, Filter, Layers3, Zap } from "lucide-react";
import { Link } from "react-router-dom";
import { compact, dashboard, dateLabel, energy, number, useApi, type Monthly, type Page, type Source, type Summary, type Tariff } from "../api";
import { PageHeading } from "../components/layout";
import { Field, FilterBar } from "../components/filters";
import { DataTable, Metric, Panel, Partial, State } from "../components/ui";
import { TariffMix, Trend } from "../components/charts";

export function Overview({ source }: { source: Source }) {
  const [dates, setDates] = useState<Record<string, string>>({});
  const summary = useApi<Summary>(dashboard + "/summary", { source, ...dates });
  const monthly = useApi<Page<Monthly>>(dashboard + "/monthly", { source, limit: 1000 });
  const tariffs = useApi<Page<Tariff>>(dashboard + "/tariffs", { source, limit: 100 });
  const s = summary.data;
  const latest = [...(monthly.data?.items || [])].reverse().slice(0, 5);
  return <>
    <PageHeading index="01" title="Energy overview" description="A consolidated view of consumption, coverage and tariff mix."
      aside={s?.start_date && s.end_date ? <div className="date-chip"><CalendarDays size={16}/>{dateLabel(s.start_date)} – {dateLabel(s.end_date)}</div> : undefined}/>
    <details className="overview-filter">
      <summary><Filter size={15}/> Filter summary dates</summary>
      <FilterBar onApply={setDates}>
        <Field label="Start date" name="start_date" type="date"/>
        <Field label="End date" name="end_date" type="date"/>
      </FilterBar>
      <p>Dates apply to the summary KPIs. Charts show the full selected source.</p>
    </details>
    <State {...summary}/>
    {s && <div className="metrics-grid">
      <Metric label="Total consumption" value={energy(s.total_kwh)} note="Across selected dataset" icon={<Zap size={21}/>}/>
      <Metric label="Recorded measures" value={compact(s.n_measures)} note="Individual observations" tone="blue" icon={<Database size={21}/>}/>
      <Metric label="Days covered" value={number(s.days)} note="Daily aggregates" tone="lime" icon={<CalendarDays size={21}/>}/>
      <Metric label="Average per day" value={energy(s.days && s.total_kwh != null ? s.total_kwh / s.days : null)}
        note={s.is_partial_period ? "Includes partial periods" : "Across observed days"} tone="sand" icon={<ChartNoAxesCombined size={21}/>}/>
    </div>}
    <div className="overview-charts">
      <Panel title="Consumption trend" subtitle="Monthly energy consumption · full source" action={<span className="badge subtle">Monthly</span>}>
        <State {...monthly}/>{monthly.data && <Trend monthly points={monthly.data.items.map(r => ({ period: r.month, value: r.total_kwh }))}/>}
      </Panel>
      <Panel title="Tariff mix" subtitle="Share of full-source consumption" action={<Layers3 className="panel-icon" size={19}/>}>
        <State {...tariffs}/>{tariffs.data && <TariffMix rows={tariffs.data.items}/>}
      </Panel>
    </div>
    <Panel title="Recent monthly periods" subtitle="Latest five periods in the selected dataset"
      action={<Link className="link-button" to="/monthly">View monthly <ChevronRight size={16}/></Link>}>
      <State {...monthly}/>
      {monthly.data && <DataTable rows={latest} rowKey={r => r.month || ""} columns={[
        { label: "Month", render: r => <strong>{dateLabel(r.month, true)}</strong> },
        { label: "Consumption", render: r => energy(r.total_kwh) },
        { label: "Households", render: r => number(r.n_households) },
        { label: "Days present", render: r => number(r.n_days_present) },
        { label: "Coverage", render: r => <Partial value={r.is_partial_period}/> },
      ]}/>}
    </Panel>
  </>;
}
