import { useEffect, useMemo, useState } from "react";
import type {
  BenchmarkComparisonRow,
  DefaultsRecord,
  PromoteDefaultsRequest,
} from "../../api/types";

function formatParamValue(value: unknown): string {
  if (value === undefined) return "—";
  if (value === null) return "null";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function formatSigned(value: number, suffix: string, decimals = 1): string {
  return `${value > 0 ? "+" : ""}${value.toFixed(decimals)}${suffix}`;
}

export function BaselineDiffCard({
  baseline,
  candidate,
  promotedDefaults,
  promoting,
  promoteError,
  onPromote,
}: {
  baseline: BenchmarkComparisonRow | null;
  candidate: BenchmarkComparisonRow | null;
  promotedDefaults: DefaultsRecord | null;
  promoting: boolean;
  promoteError: string | null;
  onPromote: (request: PromoteDefaultsRequest) => Promise<void> | void;
}) {
  const defaultRationale = useMemo(() => {
    if (!candidate) return "";
    if (!baseline || baseline.benchmark_id === candidate.benchmark_id) {
      return `Promote validated run ${candidate.benchmark_id} (${candidate.throughput_gflops.toFixed(1)} GFLOP/s)`;
    }
    const speedupPct =
      baseline.throughput_gflops > 0
        ? (candidate.throughput_gflops / baseline.throughput_gflops - 1) * 100
        : 0;
    return `Promote validated ${candidate.benchmark_id} (${formatSigned(speedupPct, "%")} GFLOP/s vs ${baseline.benchmark_id})`;
  }, [baseline, candidate]);

  const [rationale, setRationale] = useState<string>(defaultRationale);

  useEffect(() => {
    setRationale(defaultRationale);
  }, [defaultRationale]);

  const paramDiffRows = useMemo(() => {
    if (!candidate) return [];
    const baseParams = baseline?.params_used ?? {};
    const candParams = candidate.params_used ?? {};
    return Array.from(new Set([...Object.keys(baseParams), ...Object.keys(candParams)]))
      .sort()
      .map((key) => {
        const before = formatParamValue(baseParams[key]);
        const after = formatParamValue(candParams[key]);
        return { key, before, after, changed: before !== after };
      });
  }, [baseline, candidate]);

  if (!candidate) return null;

  const refBaseline = baseline ?? candidate;
  const speedupPct =
    refBaseline.throughput_gflops > 0
      ? (candidate.throughput_gflops / refBaseline.throughput_gflops - 1) * 100
      : 0;
  const timeDeltaSec = candidate.time_to_solution_s - refBaseline.time_to_solution_s;
  const memoryDeltaGb = candidate.memory_hwm_gb - refBaseline.memory_hwm_gb;
  const canPromote = candidate.validation_passed === true && !promoting;
  const isPromotedMatch =
    promotedDefaults !== null &&
    promotedDefaults.source_benchmark_id === candidate.benchmark_id &&
    promotedDefaults.source_operation_id === candidate.operation_id;

  const disabledReason =
    candidate.validation_passed !== true
      ? `Promotion blocked: operation ${candidate.operation_id} has not passed validation (validation_passed is false).`
      : null;

  const metricTiles = [
    {
      label: "Speedup vs Baseline",
      value: formatSigned(speedupPct, "%"),
      tone: speedupPct >= 0 ? "text-emerald-700" : "text-rose-700",
      detail: `${candidate.throughput_gflops.toFixed(1)} vs ${refBaseline.throughput_gflops.toFixed(1)} GFLOP/s (${candidate.speedup_vs_baseline.toFixed(2)}x)`,
    },
    {
      label: "Memory HWM Delta",
      value: formatSigned(memoryDeltaGb, " GB"),
      tone: memoryDeltaGb <= 0 ? "text-emerald-700" : "text-amber-700",
      detail: `${candidate.memory_hwm_gb.toFixed(1)} vs ${refBaseline.memory_hwm_gb.toFixed(1)} GB HWM`,
    },
    {
      label: "Time-to-Solution Delta",
      value: formatSigned(timeDeltaSec, " s"),
      tone: timeDeltaSec <= 0 ? "text-emerald-700" : "text-rose-700",
      detail: `${candidate.time_to_solution_s.toFixed(1)}s vs ${refBaseline.time_to_solution_s.toFixed(1)}s`,
    },
    {
      label: "Validation Lineage",
      value: candidate.validation_id ?? "No passing report",
      tone: "text-obsidian-950 text-sm truncate",
      detail: `${candidate.solver_iterations} CG iters · ${candidate.gpu_count} GPUs`,
    },
  ];

  const handlePromoteClick = () => {
    if (!canPromote) return;
    void onPromote({
      scope_key: candidate.scope_key,
      operation_id: candidate.operation_id,
      benchmark_id: candidate.benchmark_id,
      rationale: rationale.trim() || defaultRationale,
    });
  };

  return (
    <section
      role="region"
      aria-label="Baseline vs Candidate Comparison"
      className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 rounded-t-xl border-b border-slate-200/80 bg-obsidian-950 px-5 py-4 text-slate-100">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="rounded border border-sky-400/30 bg-sky-400/10 px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-sky-200">
              Run-Bound Diff &amp; Promotion
            </span>
            <span className="rounded border border-obsidian-700 bg-obsidian-900 px-2 py-0.5 font-mono text-[11px] text-slate-200">
              {candidate.scope_key}
            </span>
          </div>
          <h3 className="mt-2 font-mono text-sm font-semibold text-white">
            Candidate {candidate.benchmark_id}{" "}
            <span className="font-sans text-xs font-normal text-slate-400">vs Baseline</span>{" "}
            {refBaseline.benchmark_id}
          </h3>
          <p className="mt-0.5 font-mono text-xs text-slate-400">
            Bound operation: {candidate.operation_id} · {candidate.site_id} · {candidate.code_name} (
            {candidate.problem_size})
          </p>
        </div>

        <div
          className={`inline-flex shrink-0 items-center gap-1.5 rounded-full border px-3 py-1 font-mono text-xs font-semibold ${
            candidate.validation_passed
              ? "border-emerald-400/40 bg-emerald-400/15 text-emerald-200"
              : "border-rose-400/40 bg-rose-400/15 text-rose-200"
          }`}
        >
          <span
            className={`h-2 w-2 rounded-full ${candidate.validation_passed ? "bg-emerald-400" : "bg-rose-400"}`}
            aria-hidden="true"
          />
          <span>
            {candidate.validation_passed
              ? `Validated · ${candidate.operation_id}`
              : `Unvalidated · ${candidate.operation_id}`}
          </span>
        </div>
      </div>

      <div className="space-y-5 p-5">
        <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-4">
          {metricTiles.map((tile) => (
            <div key={tile.label} className="rounded-lg border border-slate-200 bg-slate-50/70 p-3.5">
              <p className="text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500">
                {tile.label}
              </p>
              <p className={`cfo-tabular mt-1.5 font-mono text-xl font-semibold ${tile.tone}`}>
                {tile.value}
              </p>
              <p className="cfo-tabular mt-0.5 font-mono text-[11px] text-slate-500">{tile.detail}</p>
            </div>
          ))}
        </div>

        <div className="grid grid-cols-1 gap-5 lg:grid-cols-12">
          <div className="lg:col-span-7">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Parameter Diff (Baseline → Candidate <code className="font-mono">params_used</code>)
            </h4>
            <div className="mt-2 overflow-hidden rounded-lg border border-slate-200">
              <table className="min-w-full divide-y divide-slate-200 text-left text-xs">
                <thead className="bg-slate-50 text-[10px] font-semibold uppercase tracking-wider text-slate-500">
                  <tr>
                    <th scope="col" className="px-3 py-2">Parameter</th>
                    <th scope="col" className="px-3 py-2">Baseline</th>
                    <th scope="col" className="px-3 py-2">Candidate</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100 bg-white font-mono text-[11px]">
                  {paramDiffRows.length > 0 ? (
                    paramDiffRows.map((row) => (
                      <tr key={row.key} className={row.changed ? "bg-iri-50/50" : undefined}>
                        <td className="px-3 py-2 font-semibold text-obsidian-900">{row.key}</td>
                        <td className="px-3 py-2 text-slate-500">{row.before}</td>
                        <td className={`px-3 py-2 ${row.changed ? "font-semibold text-iri-700" : "text-slate-700"}`}>
                          {row.after}
                        </td>
                      </tr>
                    ))
                  ) : (
                    <tr>
                      <td colSpan={3} className="px-3 py-3 text-slate-500">
                        No structured parameters recorded.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <div className="flex flex-col justify-between gap-3 rounded-lg border border-slate-200 bg-slate-50/70 p-4 lg:col-span-5">
            <div className="space-y-3">
              <div>
                <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                  Run-Bound Defaults Promotion
                </h4>
                <p className="mt-1 text-xs text-slate-600">
                  Server copies <code className="font-mono">benchmark.params_used</code> strictly from
                  this validated run — no free-form overrides permitted.
                </p>
              </div>

              <div>
                <label htmlFor="promote-rationale" className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600">
                  Promotion Rationale
                </label>
                <input
                  id="promote-rationale"
                  type="text"
                  value={rationale}
                  onChange={(e) => setRationale(e.target.value)}
                  disabled={promoting}
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <button
                type="button"
                disabled={!canPromote}
                aria-describedby={disabledReason ? "promote-blocked-reason" : undefined}
                onClick={handlePromoteClick}
                className="inline-flex w-full items-center justify-center rounded-lg bg-obsidian-900 px-4 py-2.5 text-xs font-semibold text-white shadow-sm transition-colors hover:bg-obsidian-800 disabled:cursor-not-allowed disabled:bg-slate-300 disabled:text-slate-600"
              >
                {promoting ? "Promoting to Versioned Defaults…" : "Promote to Versioned Defaults"}
              </button>

              {disabledReason ? (
                <p id="promote-blocked-reason" role="note" className="rounded-md border border-rose-200 bg-rose-50 px-3 py-2 text-[11px] font-medium text-rose-800">
                  {disabledReason}
                </p>
              ) : null}

              {promoteError ? (
                <div role="alert" className="rounded-md border border-rose-200 bg-rose-50 px-3 py-2 text-[11px] text-rose-900">
                  <span className="font-semibold">Promotion rejected: </span>
                  <span className="font-mono">{promoteError}</span>
                </div>
              ) : null}

              {isPromotedMatch && promotedDefaults ? (
                <div role="status" className="rounded-md border border-emerald-200 bg-emerald-50 px-3 py-2.5 text-xs text-emerald-950">
                  <p className="font-semibold text-emerald-900">
                    Promoted Defaults Version v{promotedDefaults.version} active
                  </p>
                  <p className="mt-0.5 font-mono text-[11px] text-emerald-800">
                    {promotedDefaults.scope_key} · val:{promotedDefaults.source_validation_id}
                    {promotedDefaults.previous_version !== null ? ` · prev v${promotedDefaults.previous_version}` : ""}
                  </p>
                </div>
              ) : null}
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
