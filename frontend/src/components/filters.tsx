import { useState, type FormEvent, type ReactNode } from "react";
import { Filter, RotateCcw } from "lucide-react";

export function useFilters() {
  const [filters, setFilters] = useState<Record<string, string>>({});
  const [offset, setOffset] = useState(0);
  function apply(values: Record<string, string>) {
    setFilters(values);
    setOffset(0);
  }
  return { filters, offset, setOffset, apply };
}

export function FilterBar({ children, onApply }: {
  children: ReactNode; onApply: (values: Record<string, string>) => void;
}) {
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values: Record<string, string> = {};
    new FormData(event.currentTarget).forEach((value, key) => {
      if (typeof value === "string" && value.trim()) values[key] = value.trim();
    });
    onApply(values);
  }
  return <form className="filter-bar" onSubmit={submit}>
    <div className="filter-title"><Filter size={17}/> Filters</div>
    <div className="filter-fields">{children}</div>
    <div className="filter-actions">
      <button className="secondary-button" type="reset" onClick={() => onApply({})}><RotateCcw size={15}/> Reset</button>
      <button className="primary-button" type="submit">Apply filters</button>
    </div>
  </form>;
}
export function Field({ label, name, type = "text", placeholder }: {
  label: string; name: string; type?: "text" | "date" | "month" | "number"; placeholder?: string;
}) {
  return <label className="field"><span>{label}</span><input name={name} type={type} placeholder={placeholder}/></label>;
}
export function SelectField({ label, name, options }: {
  label: string; name: string; options: { value: string; label: string }[];
}) {
  return <label className="field"><span>{label}</span><select name={name} defaultValue="">
    <option value="">All</option>{options.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
  </select></label>;
}
export const tariffOptions = [{ value: "Std", label: "Standard (Std)" }, { value: "ToU", label: "Time of use (ToU)" }];
