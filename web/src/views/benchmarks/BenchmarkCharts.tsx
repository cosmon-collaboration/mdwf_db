import { useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { BenchmarkComparisonRow } from "../../api/types";

interface ChartDatum {
  label: string;
  benchmark_id: string;
  operation_id: string;
  site_id: string;
  siteLabel: string;
  code_name: string;
  ogeom: string;
  rhs_batch: string;
  precision: string;
  throughput_gflops: number;
  time_to_solution_s: number;
  memory_hwm_gb: number;
  color: string;
}

type SecondaryMetric = "time_to_solution_s" | "memory_hwm_gb";

const SITE_META: Record<
  string,
  { short: string; name: string; color: string; dotClass: string }
> = {
  "nersc-perlmutter": {
    short: "PM",
    name: "NERSC Perlmutter",
    color: "#0270a8",
    dotClass: "bg-iri-600",
  },
  "olcf-frontier-sim": {
    short: "FR",
    name: "OLCF Frontier",
    color: "#059669",
    dotClass: "bg-emerald-600",
  },
};

function getSiteMeta(siteId: string) {
  return (
    SITE_META[siteId] ?? {
      short: siteId.slice(0, 6).toUpperCase(),
      name: siteId,
      color: "#475569",
      dotClass: "bg-slate-600",
    }
  );
}

function readParam(params: Record<string, unknown>, key: string): string {
  const value = params[key];
  return value === null || value === undefined || value === "" ? "—" : String(value);
}

function BenchmarkTooltip({
  active,
  payload,
}: {
  active?: boolean;
  payload?: Array<{ payload?: ChartDatum }>;
}) {
  const datum = payload?.[0]?.payload;
  if (!active || !datum) return null;
  return (
    <div className="rounded-lg border border-slate-200 bg-obsidian-950/95 p-3 text-xs text-slate-100 shadow-lg">
      <p className="font-mono font-semibold text-white">{datum.benchmark_id}</p>
      <p className="mt-0.5 font-mono text-[11px] text-sky-300">
        {datum.siteLabel} · {datum.code_name} · op:{datum.operation_id}
      </p>
      <dl className="cfo-tabular mt-2 space-y-0.5 font-mono text-[11px]">
        <div className="flex justify-between gap-4">
          <dt className="text-slate-400">Throughput</dt>
          <dd className="text-white">{datum.throughput_gflops.toFixed(1)} GFLOP/s</dd>
        </div>
        <div className="flex justify-between gap-4">
          <dt className="text-slate-400">Time to solution</dt>
          <dd className="text-white">{datum.time_to_solution_s.toFixed(1)} s</dd>
        </div>
        <div className="flex justify-between gap-4">
          <dt className="text-slate-400">Memory HWM</dt>
          <dd className="text-white">{datum.memory_hwm_gb.toFixed(1)} GB</dd>
        </div>
        <div className="flex justify-between gap-4">
          <dt className="text-slate-400">Config</dt>
          <dd className="text-slate-200">
            ogeom={datum.ogeom} · rhs={datum.rhs_batch} · {datum.precision}
          </dd>
        </div>
      </dl>
    </div>
  );
}

function ResponsiveBarWrapper({
  data,
  dataKey,
  unit,
  chartTitle,
}: {
  data: ChartDatum[];
  dataKey: "throughput_gflops" | SecondaryMetric;
  unit: string;
  chartTitle: string;
}) {
  const supportsResizeObserver = typeof ResizeObserver !== "undefined";
  const chart = (
    <BarChart
      width={supportsResizeObserver ? undefined : 500}
      height={supportsResizeObserver ? undefined : 230}
      data={data}
      margin={{ top: 10, right: 16, left: 4, bottom: 24 }}
    >
      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
      <XAxis dataKey="label" tick={{ fontSize: 11, fill: "#475569" }} angle={-14} textAnchor="end" height={48} interval={0} />
      <YAxis tick={{ fontSize: 11, fill: "#475569" }} width={62} unit={` ${unit}`} />
      <Tooltip content={<BenchmarkTooltip />} />
      <Bar dataKey={dataKey} name={chartTitle} radius={[5, 5, 0, 0]} maxBarSize={44} isAnimationActive={false}>
        {data.map((entry) => (
          <Cell key={`${dataKey}-${entry.benchmark_id}`} fill={entry.color} />
        ))}
      </Bar>
    </BarChart>
  );

  return supportsResizeObserver ? (
    <div className="h-60 w-full" aria-label={chartTitle}>
      <ResponsiveContainer width="100%" height="100%">
        {chart}
      </ResponsiveContainer>
    </div>
  ) : (
    <div className="overflow-x-auto" aria-label={chartTitle}>
      {chart}
    </div>
  );
}

export function BenchmarkCharts({ benchmarks }: { benchmarks: BenchmarkComparisonRow[] }) {
  const [secondaryMetric, setSecondaryMetric] = useState<SecondaryMetric>("time_to_solution_s");

  const chartData = useMemo<ChartDatum[]>(() => {
    const labelCounts = new Map<string, number>();
    return benchmarks.map((row) => {
      const meta = getSiteMeta(row.site_id);
      const ogeom = readParam(row.params_used, "ogeom");
      const rhsBatch = readParam(row.params_used, "rhs_batch");
      const precision = readParam(row.params_used, "precision");
      const precShort = precision === "double" ? "fp64" : precision === "mixed" ? "mix" : precision;
      const baseLabel = `${meta.short} ${ogeom} b${rhsBatch} ${precShort}`;
      const seen = labelCounts.get(baseLabel) ?? 0;
      labelCounts.set(baseLabel, seen + 1);
      return {
        label: seen > 0 ? `${baseLabel} #${seen + 1}` : baseLabel,
        benchmark_id: row.benchmark_id,
        operation_id: row.operation_id,
        site_id: row.site_id,
        siteLabel: meta.name,
        code_name: row.code_name,
        ogeom,
        rhs_batch: rhsBatch,
        precision,
        throughput_gflops: row.throughput_gflops,
        time_to_solution_s: row.time_to_solution_s,
        memory_hwm_gb: row.memory_hwm_gb,
        color: meta.color,
      };
    });
  }, [benchmarks]);

  const sitePeaks = useMemo(() => {
    const grouped = new Map<string, { site_id: string; name: string; dotClass: string; bestGflops: number }>();
    for (const row of benchmarks) {
      const meta = getSiteMeta(row.site_id);
      const current = grouped.get(row.site_id);
      if (!current) {
        grouped.set(row.site_id, { site_id: row.site_id, name: meta.name, dotClass: meta.dotClass, bestGflops: row.throughput_gflops });
      } else {
        current.bestGflops = Math.max(current.bestGflops, row.throughput_gflops);
      }
    }
    return Array.from(grouped.values());
  }, [benchmarks]);

  return (
    <section
      role="region"
      aria-label="Cross-Facility Benchmark Charts"
      className="rounded-xl border border-slate-200/90 bg-white p-5 shadow-panel"
    >
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-100 pb-4">
        <div>
          <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
            Cross-Facility Performance Comparison
          </h3>
          <p className="mt-0.5 text-xs text-slate-500">
            Comparing <code className="font-mono">throughput_gflops</code> and{" "}
            <code className="font-mono">time_to_solution_s</code> across Perlmutter vs Frontier configs (
            <code className="font-mono">ogeom</code>, <code className="font-mono">rhs_batch</code>,{" "}
            <code className="font-mono">precision</code>).
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {sitePeaks.map((site) => (
            <span
              key={site.site_id}
              className="cfo-tabular inline-flex items-center gap-1.5 rounded-full border border-slate-200 bg-slate-50 px-2.5 py-1 text-[11px] text-slate-700"
            >
              <span className={`h-2 w-2 rounded-full ${site.dotClass}`} aria-hidden="true" />
              <span className="font-semibold text-obsidian-900">{site.name}</span>
              <span className="font-mono text-slate-500">peak {site.bestGflops.toFixed(1)} GFLOP/s</span>
            </span>
          ))}
        </div>
      </div>

      <div className="mt-5 grid grid-cols-1 gap-6 xl:grid-cols-2">
        <div className="rounded-lg border border-slate-200/80 bg-slate-50/40 p-4">
          <div className="mb-2 flex items-center justify-between gap-2">
            <h4 className="text-xs font-semibold uppercase tracking-[0.08em] text-slate-600">
              Throughput (GFLOP/s · Higher is better)
            </h4>
            <span className="font-mono text-[11px] text-slate-500">
              {chartData.length} {chartData.length === 1 ? "run" : "runs"}
            </span>
          </div>
          <ResponsiveBarWrapper data={chartData} dataKey="throughput_gflops" unit="GF/s" chartTitle="Throughput GFLOP/s by site and config" />
        </div>

        <div className="rounded-lg border border-slate-200/80 bg-slate-50/40 p-4">
          <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
            <h4 className="text-xs font-semibold uppercase tracking-[0.08em] text-slate-600">
              {secondaryMetric === "time_to_solution_s"
                ? "Time to Solution (s · Lower is better)"
                : "Memory HWM (GB · Lower is better)"}
            </h4>
            <div className="inline-flex rounded-md border border-slate-200 bg-white p-0.5 text-[11px]">
              {(
                [
                  ["time_to_solution_s", "Time (s)"],
                  ["memory_hwm_gb", "Memory (GB)"],
                ] as const
              ).map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  aria-pressed={secondaryMetric === key}
                  onClick={() => setSecondaryMetric(key)}
                  className={`rounded px-2 py-0.5 font-medium transition-colors ${
                    secondaryMetric === key ? "bg-obsidian-900 text-white" : "text-slate-600 hover:text-obsidian-900"
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>
          </div>
          <ResponsiveBarWrapper
            data={chartData}
            dataKey={secondaryMetric}
            unit={secondaryMetric === "time_to_solution_s" ? "s" : "GB"}
            chartTitle={
              secondaryMetric === "time_to_solution_s"
                ? "Time to solution seconds by site and config"
                : "Memory HWM gigabytes by site and config"
            }
          />
        </div>
      </div>
    </section>
  );
}
