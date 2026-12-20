import axios from "axios";
import { useCallback, useEffect, useState } from "react";

export type Source = "batch" | "stream";
export type Nullable<T> = T | null;
type N = Nullable<number>;
type S = Nullable<string>;
type B = Nullable<boolean>;
export interface GoldRow { data_source: S; gold_processed_at: S }
export interface Daily extends GoldRow {
  reading_date: S; n_households: N; n_measures: N; total_kwh: N;
  n_distinct_slots: N; avg_kwh_per_measure: N; avg_kwh_per_household: N; is_partial_period: B;
}
export interface Monthly extends GoldRow {
  month: S; n_households: N; n_measures: N; total_kwh: N; n_days_present: N;
  n_distinct_slots: N; expected_days_in_month: N; expected_slots_in_month: N;
  is_partial_period: B; avg_kwh_per_measure: N; avg_kwh_per_household: N;
  prev_month_total_kwh: N; mom_pct_change: N;
}
export interface Tariff extends GoldRow {
  tariff: S; n_households: N; n_measures: N; total_kwh: N; max_kwh: N;
  avg_kwh_per_measure: N; avg_kwh_per_household: N;
}
export interface Peak extends GoldRow {
  hour_london: N; day_of_week_london: N; tariff: S; n_households: N; n_measures: N;
  total_kwh: N; max_kwh: N; avg_kwh_per_measure: N; is_weekend: B; is_peak_window: B;
  share_of_tariff_kwh_pct: N; peak_kwh_share_in_tariff_pct: N;
}
export interface Household extends GoldRow {
  lcl_id: S; tariff: S; n_measures: N; total_kwh: N; max_kwh: N;
  first_ts: S; last_ts: S; avg_kwh_per_measure: N; expected_slots: N;
  completeness_pct: N; is_partial_period: B;
}
export interface Page<T> {
  source: Source; delta_version: number; total: number; limit: number; offset: number; items: T[];
}
export interface Summary {
  source: Source; delta_version: number; start_date: S; end_date: S; days: number;
  total_kwh: N; n_measures: N; is_partial_period: B;
}
export type Params = Record<string, string | number | boolean | undefined>;

const api = axios.create({ baseURL: "/", timeout: 30000 });

export function useApi<T>(path: string, params: Params = {}) {
  const key = JSON.stringify(params);
  const [revision, setRevision] = useState(0);
  const [state, setState] = useState<{ key: string; data?: T; error?: string }>({ key: "" });
  const requestKey = path + key + revision;
  const retry = useCallback(() => setRevision(v => v + 1), []);
  useEffect(() => {
    const controller = new AbortController();
    api.get<T>(path, { params: JSON.parse(key), signal: controller.signal })
      .then(response => setState({ key: requestKey, data: response.data }))
      .catch(error => {
        if (!axios.isCancel(error)) {
          const message = axios.isAxiosError(error) && error.response
            ? `API returned HTTP ${error.response.status}`
            : "Unable to reach the dashboard API.";
          setState({ key: requestKey, error: message });
        }
      });
    return () => controller.abort();
  }, [path, key, requestKey]);
  return {
    data: state.key === requestKey ? state.data : undefined,
    error: state.key === requestKey ? state.error : undefined,
    loading: state.key !== requestKey,
    retry,
  };
}

export const dashboard = "/api/dashboard";
export const number = (v: number | null | undefined, digits = 0) =>
  v == null ? "—" : new Intl.NumberFormat("en-GB", { maximumFractionDigits: digits }).format(v);
export const compact = (v: number | null | undefined) =>
  v == null ? "—" : new Intl.NumberFormat("en-GB", { notation: "compact", maximumFractionDigits: 1 }).format(v);
export function energy(v: number | null | undefined) {
  if (v == null) return "—";
  const units = [[1e6, "GWh"], [1e3, "MWh"], [1, "kWh"]] as const;
  const [factor, unit] = units.find(([factor]) => Math.abs(v) >= factor) ?? units[2];
  return `${number(v / factor, 2)} ${unit}`;
}
export function dateLabel(v: string | null | undefined, monthOnly = false) {
  if (!v) return "—";
  const date = new Date(monthOnly ? v + "-01T00:00:00Z" : v.slice(0, 10) + "T00:00:00Z");
  if (Number.isNaN(date.getTime())) return v;
  return new Intl.DateTimeFormat("en-GB", {
    day: monthOnly ? undefined : "numeric", month: "short", year: "numeric", timeZone: "UTC",
  }).format(date);
}
