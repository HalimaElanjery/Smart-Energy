import { CalendarDays, ChartNoAxesCombined, Layers3 } from "lucide-react";
import { dashboard, dateLabel, energy, number, useApi, type Daily, type Monthly, type Page, type Source } from "../api";
import { PageHeading } from "../components/layout";
import { Field, FilterBar, useFilters } from "../components/filters";
import { DataTable, Metric, Pagination, Panel, Partial, State } from "../components/ui";
import { Trend } from "../components/charts";

type Period = Daily | Monthly;
const LIMIT = 12;

export function Consumption({ source, mode }: { source: Source; mode: "daily" | "monthly" }) {
  const { filters, offset, setOffset, apply } = useFilters();
  const chart = useApi<Page<Period>>(dashboard + "/" + mode, { source, ...filters, limit: 1000 });
  const table = useApi<Page<Period>>(dashboard + "/" + mode, { source, ...filters, limit: LIMIT, offset });
  const monthly = mode === "monthly";
  const period = (r: Period) => "month" in r ? r.month : r.reading_date;
  const rows = chart.data?.items || [];
  const partial = rows.filter(r => r.is_partial_period).length;
  return <>
    <PageHeading index={monthly ? "03" : "02"} title={monthly ? "Monthly consumption" : "Daily consumption"}
      description={monthly ? "Explore monthly energy totals and changes over time." : "Explore daily energy consumption and dataset coverage."}/>
    <FilterBar onApply={apply}>
      <Field label={monthly ? "Start month" : "Start date"} name={monthly ? "start_month" : "start_date"} type={monthly ? "month" : "date"}/>
      <Field label={monthly ? "End month" : "End date"} name={monthly ? "end_month" : "end_date"} type={monthly ? "month" : "date"}/>
    </FilterBar>
    {chart.data && <div className="metrics-grid three">
      <Metric label="Periods found" value={number(chart.data.total)} note={monthly ? "Monthly records" : "Daily records"} icon={<CalendarDays size={21}/>}/>
      <Metric label="Consumption" value={energy(rows.reduce((s, r) => s + (r.total_kwh || 0), 0))}
        note={chart.data.total > 1000 ? "First 1,000 records" : "Filtered periods"} tone="blue" icon={<ChartNoAxesCombined size={21}/>}/>
      <Metric label="Partial periods" value={number(partial)} note="In displayed records" tone="sand" icon={<Layers3 size={21}/>}/>
    </div>}
    <Panel title="Consumption trend" subtitle={chart.data && chart.data.total > 1000 ? "First 1,000 matching periods" : "Energy by period"}>
      <State {...chart}/>{chart.data && <Trend monthly={monthly} points={rows.map(r => ({ period: period(r), value: r.total_kwh }))}/>}
    </Panel>
    <Panel title={monthly ? "Monthly records" : "Daily records"} subtitle="Filtered Gold data">
      <State {...table}/>{table.data && <>
        <DataTable rows={table.data.items} rowKey={r => period(r) || ""} columns={[
          { label: monthly ? "Month" : "Date", render: r => <strong>{dateLabel(period(r), monthly)}</strong> },
          { label: "Consumption", render: r => energy(r.total_kwh) },
          { label: "Households", render: r => number(r.n_households) },
          { label: "Measures", render: r => number(r.n_measures) },
          { label: "Avg / measure", render: r => r.avg_kwh_per_measure == null ? "—" : number(r.avg_kwh_per_measure, 3) + " kWh" },
          { label: "Coverage", render: r => <Partial value={r.is_partial_period}/> },
          ...(monthly ? [{ label: "MoM change", render: (r: Period) =>
            "mom_pct_change" in r && r.mom_pct_change != null ? number(r.mom_pct_change, 1) + "%" : "—" }] : []),
        ]}/>
        <Pagination total={table.data.total} offset={offset} limit={LIMIT} onChange={setOffset}/>
      </>}
    </Panel>
  </>;
}
