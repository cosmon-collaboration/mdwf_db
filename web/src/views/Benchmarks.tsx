import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, fetchBenchmarks, promoteDefaults } from "../api/client";
import type {
  BenchmarkComparisonRow,
  DefaultsRecord,
  PromoteDefaultsRequest,
} from "../api/types";
import { BaselineDiffCard } from "./benchmarks/BaselineDiffCard";
import { BenchmarkCharts } from "./benchmarks/BenchmarkCharts";

const KNOWN_CODES = ["grid", "quda", "wit"] as const;
const KNOWN_SITES = ["nersc-perlmutter", "olcf-frontier-sim"] as const;

function isAbortError(err: unknown): boolean {
  return (err instanceof DOMException || err instanceof Error) && err.name === "AbortError";
}

function errorText(err: unknown, fallback: string): string {
  if (err instanceof ApiError) return err.message;
  return err instanceof Error && err.message ? err.message : fallback;
}

function formatUtc(iso: string | null): string {
  if (!iso) return "—";
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime()) ? iso : `${parsed.toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function paramVal(params: Record<string, unknown>, key: string): string {
  const val = params[key];
  return val === null || val === undefined || val === "" ? "—" : String(val);
}

export function Benchmarks() {
  const [benchmarks, setBenchmarks] = useState<BenchmarkComparisonRow[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);

  const [codeFilter, setCodeFilter] = useState("all");
  const [siteFilter, setSiteFilter] = useState("all");
  const [baselineId, setBaselineId] = useState<string | null>(null);
  const [candidateId, setCandidateId] = useState<string | null>(null);

  const [promoting, setPromoting] = useState(false);
  const [promoteError, setPromoteError] = useState<string | null>(null);
  const [promotedDefaults, setPromotedDefaults] = useState<DefaultsRecord | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const hasLoadedRef = useRef(false);

  const loadBenchmarks = useCallback(async (isManualRefresh: boolean) => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    if (isManualRefresh || hasLoadedRef.current) setRefreshing(true);
    else setLoading(true);
    setError(null);

    try {
      const payload = await fetchBenchmarks(undefined, controller.signal);
      setBenchmarks(Array.isArray(payload.benchmarks) ? payload.benchmarks : []);
      setLastSyncedAt(new Date().toISOString());
      hasLoadedRef.current = true;
    } catch (err: unknown) {
      if (isAbortError(err)) return;
      setError(errorText(err, "Unable to load cross-facility benchmarks."));
    } finally {
      if (abortRef.current === controller) {
        setLoading(false);
        setRefreshing(false);
      }
    }
  }, []);

  useEffect(() => {
    void loadBenchmarks(false);
    return () => abortRef.current?.abort();
  }, [loadBenchmarks]);

  const discoveredCodes = useMemo(() => Array.from(new Set([...KNOWN_CODES, ...benchmarks.map((b) => b.code_name)])), [benchmarks]);
  const discoveredSites = useMemo(() => Array.from(new Set([...KNOWN_SITES, ...benchmarks.map((b) => b.site_id)])), [benchmarks]);
  const filtered = useMemo(
    () => benchmarks.filter((row) => (codeFilter === "all" || row.code_name === codeFilter) && (siteFilter === "all" || row.site_id === siteFilter)),
    [benchmarks, codeFilter, siteFilter],
  );

  const candidateRow = useMemo(
    () => filtered.find((b) => b.benchmark_id === candidateId) ?? filtered[0] ?? null,
    [filtered, candidateId],
  );
  const baselineRow = useMemo(() => {
    const explicit = filtered.find((b) => b.benchmark_id === baselineId);
    if (explicit) return explicit;
    return (
      filtered.find((b) => Math.abs(b.speedup_vs_baseline - 1) < 1e-6) ??
      filtered[filtered.length - 1] ??
      filtered[0] ??
      null
    );
  }, [filtered, baselineId]);

  const kpiCards = useMemo(() => {
    const validated = filtered.filter((b) => b.validation_passed).length;
    const peak = filtered.reduce<BenchmarkComparisonRow | null>((best, row) => (!best || row.throughput_gflops > best.throughput_gflops ? row : best), null);
    const fastest = filtered.reduce<BenchmarkComparisonRow | null>((best, row) => (!best || row.time_to_solution_s < best.time_to_solution_s ? row : best), null);
    const siteCount = new Set(filtered.map((b) => b.site_id)).size;
    return [
      { label: "Tracked Benchmarks", value: String(filtered.length), sub: `Across ${siteCount} ${siteCount === 1 ? "site" : "sites"}` },
      { label: "Peak Throughput", value: peak ? `${peak.throughput_gflops.toFixed(1)} GF/s` : "—", sub: peak ? `${peak.site_id} · ${peak.code_name}` : "No runs" },
      { label: "Fastest Time to Solution", value: fastest ? `${fastest.time_to_solution_s.toFixed(1)}s` : "—", sub: fastest ? fastest.benchmark_id : "No runs" },
      { label: "Validated Runs", value: `${validated} / ${filtered.length}`, sub: "Eligible for run-bound defaults promotion" },
    ];
  }, [filtered]);

  const handlePromote = async (request: PromoteDefaultsRequest) => {
    setPromoting(true);
    setPromoteError(null);
    try {
      const response = await promoteDefaults(request);
      setPromotedDefaults(response.defaults);
    } catch (err: unknown) {
      setPromoteError(errorText(err, "Unable to promote benchmark defaults."));
    } finally {
      setPromoting(false);
    }
  };

  const filtersActive = codeFilter !== "all" || siteFilter !== "all";

  return (
    <div className="space-y-6" aria-busy={loading || refreshing}>
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-[11px] font-semibold uppercase tracking-[0.12em] text-iri-700">
            Performance &amp; Defaults · View 3
          </p>
          <h2 className="mt-1 text-2xl font-semibold tracking-tight text-obsidian-950">
            Cross-Facility Benchmarks
          </h2>
          <p className="mt-1 max-w-2xl text-sm text-slate-600">
            Compare Perlmutter and Frontier USQCD throughput, time to solution, and memory HWM, then
            promote validated runs into versioned defaults.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-3">
          {lastSyncedAt ? <span className="cfo-tabular font-mono text-xs text-slate-500">Synced {formatUtc(lastSyncedAt)}</span> : null}
          <button type="button" onClick={() => void loadBenchmarks(true)} disabled={loading || refreshing} className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 shadow-sm hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60">
            {refreshing ? "Refreshing…" : "Refresh"}
          </button>
        </div>
      </div>

      {error && benchmarks.length > 0 ? (
        <div role="alert" className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-amber-200 bg-amber-50 px-4 py-3 text-xs text-amber-900">
          <span>Refresh failed ({error}). Showing last benchmark snapshot.</span>
          <button type="button" onClick={() => void loadBenchmarks(true)} className="rounded-md border border-amber-300 bg-white px-2.5 py-1 font-semibold text-amber-900 hover:bg-amber-100">
            Retry
          </button>
        </div>
      ) : null}

      {loading ? (
        <div role="status" aria-label="Loading benchmark comparisons" className="space-y-4">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
            {[0, 1, 2, 3].map((slot) => <div key={slot} className="h-24 animate-pulse rounded-xl border border-slate-200 bg-white p-4" />)}
          </div>
          <div className="h-64 animate-pulse rounded-xl border border-slate-200 bg-white p-5" />
        </div>
      ) : error && benchmarks.length === 0 ? (
        <section role="alert" className="rounded-xl border border-rose-200 bg-white p-6 shadow-panel">
          <p className="text-xs font-semibold uppercase tracking-[0.08em] text-rose-700">Benchmarks API Unavailable</p>
          <p className="mt-1 font-mono text-xs text-slate-600">{error}</p>
          <button type="button" onClick={() => void loadBenchmarks(true)} className="mt-4 rounded-lg bg-obsidian-900 px-4 py-2 text-xs font-semibold text-white hover:bg-obsidian-800">
            Retry connection
          </button>
        </section>
      ) : benchmarks.length === 0 ? (
        <section className="rounded-xl border border-dashed border-slate-300 bg-white p-8 text-center shadow-panel">
          <h3 className="text-base font-semibold text-obsidian-950">No USQCD benchmark runs recorded yet</h3>
          <p className="mx-auto mt-1.5 max-w-md text-xs text-slate-600">
            Submit and sync a <code className="font-mono">usqcd-benchmark</code> job on Perlmutter or Frontier to populate throughput and defaults lineage.
          </p>
        </section>
      ) : (
        <>
          <section aria-label="Benchmark telemetry summary" className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
            {kpiCards.map((card) => (
              <div key={card.label} className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
                <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">{card.label}</p>
                <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">{card.value}</p>
                <p className="mt-1 truncate font-mono text-xs text-slate-500">{card.sub}</p>
              </div>
            ))}
          </section>

          {filtered.length > 0 ? (
            <>
              <BenchmarkCharts benchmarks={filtered} />
              <BaselineDiffCard baseline={baselineRow} candidate={candidateRow} promotedDefaults={promotedDefaults} promoting={promoting} promoteError={promoteError} onPromote={handlePromote} />
            </>
          ) : null}

          <section role="region" aria-label="Ranked Benchmarks" className="rounded-xl border border-slate-200/90 bg-white shadow-panel">
            <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-200/80 px-5 py-4">
              <div>
                <h3 className="text-base font-semibold tracking-tight text-obsidian-950">Ranked Benchmark Lineage</h3>
                <p className="cfo-tabular mt-0.5 text-xs text-slate-500">
                  Showing {filtered.length} of {benchmarks.length} runs. Select Baseline &amp; Candidate rows to inspect diffs.
                </p>
              </div>
              <div className="flex flex-wrap items-center gap-3">
                <label className="flex items-center gap-2 text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500">
                  <span>Code</span>
                  <select aria-label="Filter by code" value={codeFilter} onChange={(e) => setCodeFilter(e.target.value)} className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs font-normal normal-case text-obsidian-950 focus:border-iri-600 focus:outline-none">
                    <option value="all">All codes</option>
                    {discoveredCodes.map((code) => <option key={code} value={code}>{code}</option>)}
                  </select>
                </label>
                <label className="flex items-center gap-2 text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500">
                  <span>Site</span>
                  <select aria-label="Filter by site" value={siteFilter} onChange={(e) => setSiteFilter(e.target.value)} className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs font-normal normal-case text-obsidian-950 focus:border-iri-600 focus:outline-none">
                    <option value="all">All sites</option>
                    {discoveredSites.map((site) => <option key={site} value={site}>{site}</option>)}
                  </select>
                </label>
                {filtersActive ? (
                  <button type="button" onClick={() => { setCodeFilter("all"); setSiteFilter("all"); }} className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs font-semibold text-slate-700 hover:bg-slate-100">
                    Reset
                  </button>
                ) : null}
              </div>
            </div>

            {filtered.length === 0 ? (
              <div className="p-8 text-center text-xs text-slate-600">No benchmark runs match the selected filters.</div>
            ) : (
              <div className="overflow-x-auto">
                <table className="min-w-full divide-y divide-slate-200/90 text-left text-xs">
                  <thead className="bg-slate-50/90 text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500">
                    <tr>
                      <th scope="col" className="px-5 py-3">Benchmark / Operation</th>
                      <th scope="col" className="px-4 py-3">Site &amp; Code</th>
                      <th scope="col" className="px-4 py-3">Config</th>
                      <th scope="col" className="px-4 py-3">Throughput</th>
                      <th scope="col" className="px-4 py-3">Time / HWM</th>
                      <th scope="col" className="px-4 py-3">Validation</th>
                      <th scope="col" className="px-5 py-3 text-right">Compare</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-200/70 bg-white">
                    {filtered.map((row, idx) => {
                      const isCand = candidateRow?.benchmark_id === row.benchmark_id;
                      const isBase = baselineRow?.benchmark_id === row.benchmark_id;
                      return (
                        <tr key={row.benchmark_id} className={isCand ? "bg-iri-50/40" : "hover:bg-slate-50/80"}>
                          <td className="px-5 py-3 align-top font-mono">
                            <div className="font-semibold text-obsidian-950">#{idx + 1} {row.benchmark_id}</div>
                            <div className="mt-0.5 text-[11px] text-slate-500">op:{row.operation_id}</div>
                          </td>
                          <td className="whitespace-nowrap px-4 py-3 align-top font-mono">
                            <span className="rounded border border-slate-200 bg-slate-50 px-2 py-0.5 text-[11px] text-obsidian-900">{row.site_id}</span>
                            <div className="mt-1 text-[11px] text-slate-500">{row.code_name} · {row.problem_size} · {row.gpu_count} GPUs</div>
                          </td>
                          <td className="whitespace-nowrap px-4 py-3 align-top font-mono text-[11px] text-slate-700">
                            <div>ogeom={paramVal(row.params_used, "ogeom")}</div>
                            <div className="text-slate-500">rhs={paramVal(row.params_used, "rhs_batch")} · {paramVal(row.params_used, "precision")}</div>
                          </td>
                          <td className="cfo-tabular whitespace-nowrap px-4 py-3 align-top font-mono">
                            <div className="font-semibold text-obsidian-950">{row.throughput_gflops.toFixed(1)} GF/s</div>
                            <div className="text-[11px] text-iri-700">{row.speedup_vs_baseline.toFixed(2)}x vs base</div>
                          </td>
                          <td className="cfo-tabular whitespace-nowrap px-4 py-3 align-top font-mono text-[11px]">
                            <div className="text-obsidian-900">{row.time_to_solution_s.toFixed(1)} s</div>
                            <div className="text-slate-500">{row.memory_hwm_gb.toFixed(1)} GB</div>
                          </td>
                          <td className="whitespace-nowrap px-4 py-3 align-top font-mono text-[11px]">
                            <span className={`inline-flex items-center rounded-full border px-2 py-0.5 font-semibold ${row.validation_passed ? "border-emerald-200 bg-emerald-50 text-emerald-800" : "border-rose-200 bg-rose-50 text-rose-800"}`}>
                              {row.validation_passed ? "PASSED" : "FAILED"}
                            </span>
                            <div className="mt-0.5 text-[10px] text-slate-500">{row.validation_id ?? "unverified"}</div>
                          </td>
                          <td className="whitespace-nowrap px-5 py-3 text-right align-top">
                            <div className="inline-flex items-center gap-1.5">
                              <button type="button" aria-pressed={isBase} aria-label={`Select ${row.benchmark_id} as baseline`} onClick={() => setBaselineId(row.benchmark_id)} className={`rounded-md border px-2.5 py-1 text-[11px] font-semibold ${isBase ? "border-obsidian-900 bg-obsidian-900 text-white" : "border-slate-300 bg-white text-slate-700 hover:bg-slate-50"}`}>Baseline</button>
                              <button type="button" aria-pressed={isCand} aria-label={`Select ${row.benchmark_id} as candidate`} onClick={() => { setCandidateId(row.benchmark_id); setPromoteError(null); }} className={`rounded-md border px-2.5 py-1 text-[11px] font-semibold ${isCand ? "border-iri-600 bg-iri-600 text-white" : "border-slate-300 bg-white text-slate-700 hover:bg-slate-50"}`}>Candidate</button>
                            </div>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </>
      )}
    </div>
  );
}
