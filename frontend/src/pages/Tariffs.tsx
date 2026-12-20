import { BarChart3, Layers3, Users } from "lucide-react";
import { dashboard, energy, number, useApi, type Page, type Source, type Tariff } from "../api";
import { PageHeading } from "../components/layout";
import { FilterBar, SelectField, tariffOptions, useFilters } from "../components/filters";
import { DataTable, Metric, Pagination, Panel, State } from "../components/ui";
import { EnergyBars, TariffMix } from "../components/charts";

const LIMIT = 10;
export function Tariffs({ source }: { source: Source }) {
  const { filters, offset, setOffset, apply } = useFilters();
  const all = useApi<Page<Tariff>>(dashboard + "/tariffs", { source, ...filters, limit: 1000 });
  const page = useApi<Page<Tariff>>(dashboard + "/tariffs", { source, ...filters, limit: LIMIT, offset });
  const rows = all.data?.items || [];
  return <>
    <PageHeading index="04" title="Tariff analysis" description="Compare consumption across standard and time-of-use tariffs."/>
    <FilterBar onApply={apply}><SelectField label="Tariff" name="tariff" options={tariffOptions}/></FilterBar>
    {all.data && <div className="metrics-grid three">
      <Metric label="Tariffs" value={number(all.data.total)} note="Matching tariff groups" icon={<Layers3 size={21}/>}/>
      <Metric label="Consumption" value={energy(rows.reduce((s, r) => s + (r.total_kwh || 0), 0))}
        note="Across displayed tariffs" tone="blue" icon={<BarChart3 size={21}/>}/>
      <Metric label="Measures" value={number(rows.reduce((s, r) => s + (r.n_measures || 0), 0))}
        note="Recorded observations" tone="lime" icon={<Users size={21}/>}/>
    </div>}
    <div className="overview-charts">
      <Panel title="Consumption by tariff" subtitle="Total energy per tariff">
        <State {...all}/>{all.data && <EnergyBars data={rows.map(r => ({ label: r.tariff || "Unknown", value: r.total_kwh }))}/>}
      </Panel>
      <Panel title="Tariff mix" subtitle="Share of displayed consumption">
        <State {...all}/>{all.data && <TariffMix rows={rows}/>}
      </Panel>
    </div>
    <Panel title="Tariff records" subtitle="Gold tariff aggregates">
      <State {...page}/>{page.data && <>
        <DataTable rows={page.data.items} rowKey={r => r.tariff || ""} columns={[
          { label: "Tariff", render: r => <strong>{r.tariff || "—"}</strong> },
          { label: "Consumption", render: r => energy(r.total_kwh) },
          { label: "Households", render: r => number(r.n_households) },
          { label: "Measures", render: r => number(r.n_measures) },
          { label: "Avg / household", render: r => r.avg_kwh_per_household == null ? "—" : number(r.avg_kwh_per_household, 2) + " kWh" },
        ]}/>
        <Pagination total={page.data.total} offset={offset} limit={LIMIT} onChange={setOffset}/>
      </>}
    </Panel>
  </>;
}
