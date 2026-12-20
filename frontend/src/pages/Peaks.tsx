import { Activity, Clock, Layers3 } from "lucide-react";
import { dashboard, energy, number, useApi, type Page, type Peak, type Source } from "../api";
import { PageHeading } from "../components/layout";
import { FilterBar, SelectField, tariffOptions, useFilters } from "../components/filters";
import { DataTable, Metric, Pagination, Panel, State } from "../components/ui";
import { EnergyBars } from "../components/charts";

const LIMIT = 12;
const days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const boolOptions = [{ value: "true", label: "Yes" }, { value: "false", label: "No" }];
export function Peaks({ source }: { source: Source }) {
  const { filters, offset, setOffset, apply } = useFilters();
  const all = useApi<Page<Peak>>(dashboard + "/peaks", { source, ...filters, limit: 1000 });
  const page = useApi<Page<Peak>>(dashboard + "/peaks", { source, ...filters, limit: LIMIT, offset });
  const rows = all.data?.items || [];
  const hours = Array.from({ length: 24 }, (_, hour) => {
    const matching = rows.filter(r => r.hour_london === hour && r.total_kwh != null);
    return { label: String(hour).padStart(2, "0") + ":00", value: matching.reduce((s, r) => s + (r.total_kwh || 0), 0), count: matching.length };
  }).filter(h => h.count > 0);
  const peakRows = rows.filter(r => r.is_peak_window).length;
  return <>
    <PageHeading index="05" title="Peak analysis" description="Explore London hourly profiles by weekday and tariff."/>
    <FilterBar onApply={apply}>
      <SelectField label="Tariff" name="tariff" options={tariffOptions}/>
      <SelectField label="Hour" name="hour" options={Array.from({ length: 24 }, (_, i) => ({ value: String(i), label: String(i).padStart(2, "0") + ":00" }))}/>
      <SelectField label="Weekday" name="day_of_week" options={days.map((label, i) => ({ value: String(i + 1), label }))}/>
      <SelectField label="Peak window" name="is_peak_window" options={boolOptions}/>
    </FilterBar>
    {all.data && <div className="metrics-grid three">
      <Metric label="Profile records" value={number(all.data.total)} note="Hour × weekday × tariff" icon={<Layers3 size={21}/>}/>
      <Metric label="Consumption" value={energy(rows.reduce((s, r) => s + (r.total_kwh || 0), 0))}
        note="Across matching profiles" tone="blue" icon={<Activity size={21}/>}/>
      <Metric label="Peak profiles" value={number(peakRows)} note="Marked as peak window" tone="sand" icon={<Clock size={21}/>}/>
    </div>}
    <Panel title="Energy by hour" subtitle="Aggregated across matching weekdays and tariffs">
      <State {...all}/>{all.data && <EnergyBars data={hours}/>}
    </Panel>
    <Panel title="Hourly profiles" subtitle="London time · Monday to Sunday">
      <State {...page}/>{page.data && <>
        <DataTable rows={page.data.items} rowKey={r => [r.day_of_week_london, r.hour_london, r.tariff].join("-")} columns={[
          { label: "Day", render: r => r.day_of_week_london ? days[r.day_of_week_london - 1] : "—" },
          { label: "Hour", render: r => r.hour_london == null ? "—" : String(r.hour_london).padStart(2, "0") + ":00" },
          { label: "Tariff", render: r => r.tariff || "—" },
          { label: "Consumption", render: r => energy(r.total_kwh) },
          { label: "Peak window", render: r => <span className={r.is_peak_window ? "badge amber" : "badge neutral"}>{r.is_peak_window ? "Peak" : "Off-peak"}</span> },
          { label: "Tariff share", render: r => r.share_of_tariff_kwh_pct == null ? "—" : number(r.share_of_tariff_kwh_pct, 2) + "%" },
        ]}/>
        <Pagination total={page.data.total} offset={offset} limit={LIMIT} onChange={setOffset}/>
      </>}
    </Panel>
  </>;
}
