import type { ReactNode } from "react";
import { AlertCircle, ChevronLeft, ChevronRight, LoaderCircle } from "lucide-react";

export function Panel({ title, subtitle, action, children, className = "" }: {
  title: string; subtitle?: string; action?: ReactNode; children: ReactNode; className?: string;
}) {
  return <section className={`panel ${className}`}>
    <div className="panel-head">
      <div><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</div>{action}
    </div>
    {children}
  </section>;
}
export function State({ loading, error, retry }: {
  loading: boolean; error?: string; retry: () => void;
}) {
  if (loading) return <div className="state" role="status"><LoaderCircle className="spin" size={20}/> Loading Gold data…</div>;
  if (error) return <div className="state error" role="alert"><AlertCircle size={20}/>{error}
    <button className="text-button" onClick={retry}>Try again</button></div>;
  return null;
}
export function Partial({ value }: { value: boolean | null | undefined }) {
  return value ? <span className="badge amber">Partial</span> :
    value === false ? <span className="badge neutral">Complete</span> : <span>—</span>;
}
export function Pagination({ total, offset, limit, onChange }: {
  total: number; offset: number; limit: number; onChange: (offset: number) => void;
}) {
  return <div className="pagination">
    <span>{total ? `${offset + 1}–${Math.min(offset + limit, total)} of ${total.toLocaleString("en-GB")}` : "0 results"}</span>
    <div className="flex gap-2">
      <button className="icon-button" aria-label="Previous page" disabled={offset === 0} onClick={() => onChange(Math.max(0, offset - limit))}><ChevronLeft size={17}/></button>
      <button className="icon-button" aria-label="Next page" disabled={offset + limit >= total} onClick={() => onChange(offset + limit)}><ChevronRight size={17}/></button>
    </div>
  </div>;
}
export function Metric({ label, value, note, icon, tone = "mint" }: {
  label: string; value: string; note: string; icon: ReactNode; tone?: "mint" | "blue" | "lime" | "sand";
}) {
  return <div className="metric">
    <div className={`metric-icon ${tone}`}>{icon}</div>
    <div className="metric-label">{label}</div>
    <div className="metric-value">{value}</div>
    <div className="metric-note">{note}</div>
  </div>;
}
export function Empty() { return <div className="state">No matching records.</div>; }

export function DataTable<T>({ rows, columns, rowKey }: {
  rows: T[]; columns: { label: string; render: (row: T) => ReactNode }[]; rowKey: (row: T) => string;
}) {
  if (!rows.length) return <Empty/>;
  return <div className="table-scroll"><table>
    <thead><tr>{columns.map(c => <th key={c.label}>{c.label}</th>)}</tr></thead>
    <tbody>{rows.map(row => <tr key={rowKey(row)}>
      {columns.map(c => <td key={c.label}>{c.render(row)}</td>)}
    </tr>)}</tbody>
  </table></div>;
}
