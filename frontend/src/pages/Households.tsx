import { House, ListFilter, Gauge } from "lucide-react";
import { dashboard, dateLabel, energy, number, useApi, type Household, type Page, type Source } from "../api";
import { PageHeading } from "../components/layout";
import { Field, FilterBar, SelectField, tariffOptions, useFilters } from "../components/filters";
import { DataTable, Metric, Pagination, Panel, Partial, State } from "../components/ui";
import { EnergyBars } from "../components/charts";

const LIMIT = 12;
export function Households({ source }: { source: Source }) {
  const { filters, offset, setOffset, apply } = useFilters();
  const page = useApi<Page<Household>>(dashboard + "/households", { source, ...filters, limit: LIMIT, offset });
  const rows = page.data?.items || [];
  const completeness = rows.filter(r => r.completeness_pct != null);
  return <>
    <PageHeading index="06" title="Household analysis" description="Explore household consumption and measurement coverage."/>
    <FilterBar onApply={apply}>
      <Field label="Meter identifier" name="lcl_id" placeholder="Enter a meter identifier"/>
      <SelectField label="Tariff" name="tariff" options={tariffOptions}/>
    </FilterBar>
    {page.data && <div className="metrics-grid three">
      <Metric label="Matching households" value={number(page.data.total)} note="Unique meter records" icon={<House size={21}/>}/>
      <Metric label="Page consumption" value={energy(rows.reduce((s, r) => s + (r.total_kwh || 0), 0))}
        note="Current page only" tone="blue" icon={<ListFilter size={21}/>}/>
      <Metric label="Avg. completeness" value={completeness.length ? number(completeness.reduce((s, r) => s + (r.completeness_pct || 0), 0) / completeness.length, 1) + "%" : "—"}
        note="Current page only" tone="lime" icon={<Gauge size={21}/>}/>
    </div>}
    <Panel title="Consumption by household" subtitle="Current page · energy per meter">
      <State {...page}/>{page.data && <EnergyBars data={rows.map(r => ({ label: r.lcl_id || "Unknown", value: r.total_kwh }))}/>}
    </Panel>
    <Panel title="Household records" subtitle="Ordered by meter identifier">
      <State {...page}/>{page.data && <>
        <DataTable rows={rows} rowKey={r => r.lcl_id || ""} columns={[
          { label: "Meter ID", render: r => <strong>{r.lcl_id || "—"}</strong> },
          { label: "Tariff", render: r => r.tariff || "—" },
          { label: "Consumption", render: r => energy(r.total_kwh) },
          { label: "Measures", render: r => number(r.n_measures) },
          { label: "Completeness", render: r => r.completeness_pct == null ? "—" : number(r.completeness_pct, 1) + "%" },
          { label: "First reading", render: r => dateLabel(r.first_ts) },
          { label: "Coverage", render: r => <Partial value={r.is_partial_period}/> },
        ]}/>
        <Pagination total={page.data.total} offset={offset} limit={LIMIT} onChange={setOffset}/>
      </>}
    </Panel>
  </>;
}
