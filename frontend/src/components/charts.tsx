import {
  Area, AreaChart, Bar, BarChart, CartesianGrid, Cell, Pie, PieChart,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { compact, dateLabel, energy, number, type Tariff } from "../api";
import { Empty } from "./ui";

const COLORS = ["#16816d", "#b7d879", "#73aab2", "#e3ac65"];

function ChartTooltip({ active, payload, label }: {
  active?: boolean; payload?: readonly { value?: number | string; name?: string; color?: string }[];
  label?: string | number;
}) {
  if (!active || !payload?.length) return null;
  return <div className="chart-tooltip"><strong>{label}</strong>
    {payload.map((p, i) => <div key={i}><span className="dot" style={{ background: p.color || COLORS[i] }}/>
      {p.name}: {typeof p.value === "number" ? energy(p.value) : p.value}</div>)}
  </div>;
}

export function Trend({ points, monthly = false }: {
  points: { period: string | null; value: number | null }[]; monthly?: boolean;
}) {
  const data = points.filter(p => p.period && p.value != null).map(p => ({
    label: dateLabel(p.period, monthly), energy: p.value,
  }));
  if (!data.length) return <Empty/>;
  return <div className="chart trend-chart"><ResponsiveContainer width="100%" height="100%">
    <AreaChart data={data} margin={{ top: 12, right: 12, left: 0, bottom: 4 }}>
      <defs><linearGradient id="energyFill" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stopColor="#229b80" stopOpacity={0.3}/>
        <stop offset="100%" stopColor="#229b80" stopOpacity={0.015}/>
      </linearGradient></defs>
      <CartesianGrid vertical={false} stroke="#e3e9e4" strokeDasharray="3 5"/>
      <XAxis dataKey="label" tickLine={false} axisLine={false} tick={{ fill: "#6b7773", fontSize: 11 }}
        minTickGap={34} tickMargin={12}/>
      <YAxis tickLine={false} axisLine={false} tick={{ fill: "#6b7773", fontSize: 11 }}
        tickFormatter={v => compact(v)} width={52}/>
      <Tooltip content={<ChartTooltip/>} cursor={{ stroke: "#789c8d", strokeDasharray: "4 4" }}/>
      <Area type="monotone" dataKey="energy" name="Energy" stroke="#16816d" strokeWidth={2.6}
        fill="url(#energyFill)" dot={data.length < 4 ? { r: 4, fill: "#16816d" } : false} isAnimationActive={false}/>
    </AreaChart>
  </ResponsiveContainer></div>;
}

export function TariffMix({ rows }: { rows: Tariff[] }) {
  const data = rows.filter(r => r.total_kwh != null && r.total_kwh > 0)
    .map(r => ({ name: r.tariff || "Unknown", value: r.total_kwh! }));
  const total = data.reduce((sum, r) => sum + r.value, 0);
  if (!total) return <Empty/>;
  return <div className="mix">
    <div className="donut-wrap">
      <ResponsiveContainer width="100%" height="100%">
        <PieChart><Pie data={data} dataKey="value" nameKey="name" innerRadius="70%" outerRadius="94%"
          paddingAngle={3} stroke="none" isAnimationActive={false}>
          {data.map((r, i) => <Cell key={r.name} fill={COLORS[i % COLORS.length]}/>)}
        </Pie><Tooltip content={<ChartTooltip/>}/></PieChart>
      </ResponsiveContainer>
      <div className="donut-center"><strong>{energy(total)}</strong><span>Total energy</span></div>
    </div>
    <div className="mix-legend">{data.map((r, i) => <div className="legend-row" key={r.name}>
      <span className="dot" style={{ background: COLORS[i % COLORS.length] }}/><span>{r.name}</span>
      <strong>{number(r.value / total * 100, 1)}%</strong>
    </div>)}</div>
  </div>;
}

export function EnergyBars({ data }: { data: { label: string; value: number | null }[] }) {
  if (!data.length) return <Empty/>;
  return <div className="chart"><ResponsiveContainer width="100%" height="100%">
    <BarChart data={data} margin={{ top: 12, right: 14, left: 0, bottom: 4 }}>
      <CartesianGrid vertical={false} stroke="#e3e9e4" strokeDasharray="3 5"/>
      <XAxis dataKey="label" axisLine={false} tickLine={false} tick={{ fill: "#6b7773", fontSize: 11 }} tickMargin={10} minTickGap={12}/>
      <YAxis axisLine={false} tickLine={false} tick={{ fill: "#6b7773", fontSize: 11 }} tickFormatter={v => compact(v)} width={52}/>
      <Tooltip content={<ChartTooltip/>} cursor={{ fill: "#eff5f0" }}/>
      <Bar dataKey="value" name="Energy" fill="#16816d" radius={[5, 5, 0, 0]} maxBarSize={50} isAnimationActive={false}/>
    </BarChart>
  </ResponsiveContainer></div>;
}
