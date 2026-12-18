import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, fetchSites } from "../api/client";
import type {
  AllocationSnapshot,
  AuthProvider,
  ResourceState,
  SiteSummary,
} from "../api/types";

interface StatusPresentation {
  label: string;
  description: string;
  badgeClass: string;
  dotClass: string;
  accentBarClass: string;
}

const STATUS_STYLES: Record<ResourceState, StatusPresentation> = {
  up: {
    label: "up",
    description: "Operational",
    badgeClass: "border-emerald-200 bg-emerald-50 text-emerald-800",
    dotClass: "bg-emerald-500",
    accentBarClass: "bg-emerald-500",
  },
  degraded: {
    label: "degraded",
    description: "Degraded",
    badgeClass: "border-amber-200 bg-amber-50 text-amber-800",
    dotClass: "bg-amber-500",
    accentBarClass: "bg-amber-500",
  },
  down: {
    label: "down",
    description: "Outage",
    badgeClass: "border-rose-200 bg-rose-50 text-rose-800",
    dotClass: "bg-rose-500",
    accentBarClass: "bg-rose-500",
  },
  unknown: {
    label: "unknown",
    description: "Unreachable",
    badgeClass: "border-slate-300 bg-slate-100 text-slate-700",
    dotClass: "bg-slate-400",
    accentBarClass: "bg-slate-400",
  },
};

const AUTH_LABELS: Record<AuthProvider, string> = {
  globus_env: "Globus Auth",
  bearer_env: "Bearer Token",
  none: "Open / Mock IRI",
};

function formatHours(value: number | null | undefined): string {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return "N/A";
  }
  const hasFraction = Math.abs(value % 1) > 0.005;
  return value.toLocaleString("en-US", {
    minimumFractionDigits: hasFraction ? 1 : 0,
    maximumFractionDigits: 1,
  });
}

function formatUnit(unit: string): string {
  const normalized = unit.trim().toLowerCase();
  if (normalized === "gpu_node_hours") return "GPU node-hrs";
  if (normalized === "cpu_node_hours") return "CPU node-hrs";
  if (normalized === "node_hours") return "node-hrs";
  return unit.replace(/_/g, " ");
}

function formatUtcTimestamp(iso: string | null | undefined): string {
  if (!iso) return "—";
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  return `${parsed.toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function computeUtilizationPercent(alloc: AllocationSnapshot): number | null {
  if (
    typeof alloc.used_hours !== "number" ||
    typeof alloc.allocated_hours !== "number" ||
    !Number.isFinite(alloc.used_hours) ||
    !Number.isFinite(alloc.allocated_hours) ||
    alloc.allocated_hours <= 0
  ) {
    return null;
  }
  const raw = (alloc.used_hours / alloc.allocated_hours) * 100;
  return Math.max(0, Math.min(100, raw));
}

function barColorClass(percent: number | null): string {
  if (percent === null) return "bg-slate-300";
  if (percent >= 92) return "bg-rose-600";
  if (percent >= 78) return "bg-amber-500";
  return "bg-iri-600";
}

function isAbortError(err: unknown): boolean {
  return (
    (err instanceof DOMException || err instanceof Error) &&
    err.name === "AbortError"
  );
}

function RefreshIcon({ spinning }: { spinning: boolean }) {
  return (
    <svg
      viewBox="0 0 20 20"
      fill="none"
      aria-hidden="true"
      className={`h-4 w-4 ${spinning ? "animate-spin" : ""}`}
    >
      <path
        d="M16.25 10a6.25 6.25 0 1 1-1.6-4.18M16.25 3.75v2.75H13.5"
        stroke="currentColor"
        strokeWidth="1.75"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}

function AllocationRow({ allocation }: { allocation: AllocationSnapshot }) {
  const percent = computeUtilizationPercent(allocation);
  const percentLabel = percent !== null ? `${percent.toFixed(1)}%` : "—";
  const unitLabel = formatUnit(allocation.unit);

  return (
    <div className="rounded-lg border border-slate-200/90 bg-slate-50/80 p-3.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-2">
          <span className="inline-flex items-center rounded bg-obsidian-900 px-2 py-0.5 font-mono text-xs font-medium tracking-tight text-slate-50">
            {allocation.project_id}
          </span>
          <span className="truncate text-xs font-medium text-slate-500">
            {unitLabel}
          </span>
        </div>
        <span className="cfo-tabular font-mono text-xs font-semibold text-slate-700">
          {percentLabel} used
        </span>
      </div>

      <div
        role="progressbar"
        aria-label={`${allocation.project_id} allocation utilization`}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={percent !== null ? Math.round(percent) : 0}
        className="mt-2.5 h-2 w-full overflow-hidden rounded-full bg-slate-200/90"
      >
        <div
          className={`h-full rounded-full transition-[width] duration-300 ${barColorClass(percent)}`}
          style={{ width: `${percent ?? 0}%` }}
        />
      </div>

      <div className="cfo-allocation-metrics mt-2.5 text-xs">
        <div className="min-w-0 text-slate-600">
          <span className="text-slate-500">Consumed </span>
          <span className="cfo-tabular font-mono font-medium text-slate-900">
            {`${formatHours(allocation.used_hours)} / ${formatHours(allocation.allocated_hours)}`}
          </span>
          <span className="text-slate-500"> {unitLabel}</span>
        </div>
        <div className="cfo-tabular font-mono text-slate-700">
          <span className="font-sans text-slate-500">Remaining: </span>
          <span className="font-semibold text-obsidian-900">
            {formatHours(allocation.balance_hours)}
          </span>
          <span className="font-sans text-slate-500"> hrs</span>
        </div>
      </div>
    </div>
  );
}

function SiteCard({ site }: { site: SiteSummary }) {
  const stateKey: ResourceState =
    site.status.state in STATUS_STYLES ? site.status.state : "unknown";
  const statusStyle = STATUS_STYLES[stateKey];
  const incidents = site.status.incidents ?? [];
  const allocations = site.allocations ?? [];
  const capabilities = site.profile.capabilities ?? [];
  const gpuArch =
    typeof site.profile.toolchain_defaults?.gpu_arch === "string"
      ? site.profile.toolchain_defaults.gpu_arch
      : null;

  return (
    <article
      aria-label={site.profile.facility_name}
      className="cfo-site-card flex flex-col rounded-xl border border-slate-200/90 bg-white shadow-panel transition-shadow duration-200 hover:shadow-panel-hover"
    >
      <div className={`h-1 w-full ${statusStyle.accentBarClass}`} />

      <div className="flex flex-1 flex-col gap-5 p-6">
        <header className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0 flex-1">
            <div className="flex flex-wrap items-center gap-2">
              <span className="inline-flex items-center rounded-md border border-iri-200 bg-iri-50 px-2 py-0.5 font-mono text-[11px] font-semibold tracking-wide text-iri-700">
                IRI v2
              </span>
              <span className="inline-flex items-center rounded-md border border-slate-200 bg-slate-50 px-2 py-0.5 text-[11px] font-medium text-slate-600">
                {AUTH_LABELS[site.profile.auth_provider] ??
                  site.profile.auth_provider}
              </span>
              {gpuArch ? (
                <span className="inline-flex items-center rounded-md border border-slate-200 bg-white px-2 py-0.5 font-mono text-[11px] text-slate-600">
                  {gpuArch}
                </span>
              ) : null}
            </div>

            <h3 className="mt-2.5 text-lg font-semibold tracking-tight text-obsidian-950">
              {site.profile.facility_name}
            </h3>

            <p
              className="mt-1 truncate font-mono text-xs text-slate-500"
              title={`${site.profile.site_id} · ${site.status.resource_id}`}
            >
              <span>{site.profile.site_id}</span>
              <span className="mx-1.5 text-slate-300">/</span>
              <span>{site.status.resource_id}</span>
            </p>
          </div>

          <div
            className={`inline-flex shrink-0 items-center gap-2 rounded-full border px-3 py-1 text-xs font-semibold ${statusStyle.badgeClass}`}
            aria-label={`Facility status: ${statusStyle.label} (${statusStyle.description})`}
          >
            <span
              className={`h-2 w-2 rounded-full ${statusStyle.dotClass} ${
                stateKey === "up" ? "animate-pulse" : ""
              }`}
              aria-hidden="true"
            />
            <span className="font-mono uppercase tracking-wider">
              {statusStyle.label}
            </span>
            <span className="hidden font-normal opacity-80 sm:inline">
              · {statusStyle.description}
            </span>
          </div>
        </header>

        {site.error ? (
          <div
            role="alert"
            className="rounded-lg border border-rose-200 bg-rose-50/90 px-3.5 py-2.5 text-xs text-rose-800"
          >
            <p className="font-semibold text-rose-900">
              Facility telemetry error
            </p>
            <p className="mt-0.5 font-mono text-[11px] leading-relaxed text-rose-800">
              {site.error}
            </p>
          </div>
        ) : null}

        <section aria-label="Project allocations" className="space-y-2.5">
          <div className="flex items-center justify-between">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Compute Allocations
            </h4>
            <span className="cfo-tabular font-mono text-[11px] text-slate-500">
              {allocations.length}{" "}
              {allocations.length === 1 ? "project" : "projects"}
            </span>
          </div>

          {allocations.length > 0 ? (
            <div className="space-y-2.5">
              {allocations.map((allocation) => (
                <AllocationRow
                  key={`${allocation.site_id}:${allocation.project_id}`}
                  allocation={allocation}
                />
              ))}
            </div>
          ) : (
            <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/60 px-4 py-3 text-xs text-slate-500">
              No project allocations reported for this facility.
            </div>
          )}
        </section>

        <section aria-label="Facility incidents" className="space-y-2">
          <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Incidents &amp; Advisories
          </h4>
          {incidents.length > 0 ? (
            <div className="rounded-lg border border-amber-200/90 bg-amber-50/80 p-3.5">
              <p className="text-xs font-semibold text-amber-900">
                {incidents.length} active{" "}
                {incidents.length === 1 ? "incident" : "incidents"}
              </p>
              <ul className="mt-1.5 space-y-1.5 text-xs text-amber-950">
                {incidents.map((incident, idx) => (
                  <li key={`${idx}-${incident}`} className="flex gap-2">
                    <span
                      className="mt-1.5 h-1.5 w-1.5 shrink-0 rounded-full bg-amber-600"
                      aria-hidden="true"
                    />
                    <span className="leading-relaxed">{incident}</span>
                  </li>
                ))}
              </ul>
            </div>
          ) : (
            <div className="flex items-center gap-2 rounded-lg border border-slate-200/80 bg-slate-50/60 px-3.5 py-2.5 text-xs text-slate-600">
              <span
                className="h-2 w-2 rounded-full bg-emerald-500"
                aria-hidden="true"
              />
              <span>No active facility incidents reported.</span>
            </div>
          )}
        </section>

        <footer className="mt-auto space-y-3 border-t border-slate-100 pt-4">
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
            <div className="flex items-center gap-2">
              <span className="text-slate-500">Active operations</span>
              <span className="cfo-tabular inline-flex items-center rounded-md bg-slate-100 px-2 py-0.5 font-mono font-semibold text-obsidian-900">
                {site.active_operations}
              </span>
            </div>

            {capabilities.length > 0 ? (
              <div
                className="flex flex-wrap items-center gap-1"
                aria-label="IRI v2 capabilities"
              >
                {capabilities.map((cap) => (
                  <span
                    key={cap}
                    className="rounded border border-slate-200 bg-white px-1.5 py-0.5 font-mono text-[10px] font-medium text-slate-600"
                  >
                    {cap}
                  </span>
                ))}
              </div>
            ) : null}
          </div>

          <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1 text-[11px] text-slate-500">
            <span
              className="min-w-0 truncate font-mono"
              title={site.profile.iri_base_url}
            >
              {site.profile.iri_base_url}
            </span>
            <span className="cfo-tabular shrink-0 font-mono">
              Observed {formatUtcTimestamp(site.status.observed_at)}
            </span>
          </div>
        </footer>
      </div>
    </article>
  );
}

function OverviewSkeleton() {
  return (
    <div
      role="status"
      aria-label="Loading facility telemetry"
      data-testid="overview-loading"
      className="space-y-6"
    >
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {[0, 1, 2, 3].map((slot) => (
          <div
            key={slot}
            className="h-24 animate-pulse rounded-xl border border-slate-200 bg-white p-4"
          >
            <div className="h-3 w-24 rounded bg-slate-200" />
            <div className="mt-4 h-7 w-28 rounded bg-slate-200" />
          </div>
        ))}
      </div>

      <div className="grid grid-cols-1 gap-6 xl:grid-cols-2">
        {[0, 1].map((slot) => (
          <div
            key={slot}
            className="h-80 animate-pulse rounded-xl border border-slate-200 bg-white p-6"
          >
            <div className="flex items-start justify-between">
              <div className="space-y-2">
                <div className="h-4 w-24 rounded bg-slate-200" />
                <div className="h-6 w-48 rounded bg-slate-200" />
              </div>
              <div className="h-6 w-24 rounded-full bg-slate-200" />
            </div>
            <div className="mt-6 h-20 rounded-lg bg-slate-100" />
            <div className="mt-4 h-12 rounded-lg bg-slate-100" />
          </div>
        ))}
      </div>
    </div>
  );
}

export function Overview() {
  const [sites, setSites] = useState<SiteSummary[]>([]);
  const [loading, setLoading] = useState<boolean>(true);
  const [refreshing, setRefreshing] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const hasLoadedRef = useRef<boolean>(false);

  const loadSites = useCallback(async (isManualRefresh: boolean) => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    if (isManualRefresh || hasLoadedRef.current) {
      setRefreshing(true);
    } else {
      setLoading(true);
    }
    setError(null);

    try {
      const payload = await fetchSites(controller.signal);
      setSites(Array.isArray(payload.sites) ? payload.sites : []);
      setLastSyncedAt(new Date().toISOString());
      hasLoadedRef.current = true;
    } catch (err: unknown) {
      if (isAbortError(err)) {
        return;
      }
      if (err instanceof ApiError) {
        setError(err.message);
      } else if (err instanceof Error) {
        setError(err.message);
      } else {
        setError("Unable to load cross-facility telemetry.");
      }
    } finally {
      if (abortRef.current === controller) {
        setLoading(false);
        setRefreshing(false);
      }
    }
  }, []);

  useEffect(() => {
    void loadSites(false);
    return () => {
      abortRef.current?.abort();
    };
  }, [loadSites]);

  const fleetSummary = useMemo(() => {
    const upCount = sites.filter((s) => s.status.state === "up").length;
    const incidentCount = sites.reduce(
      (sum, s) => sum + (s.status.incidents?.length ?? 0),
      0,
    );
    const activeOps = sites.reduce(
      (sum, s) => sum + (s.active_operations ?? 0),
      0,
    );

    const unitTotals = new Map<
      string,
      { used: number; allocated: number; balance: number; hasAlloc: boolean; hasBal: boolean }
    >();

    for (const site of sites) {
      for (const alloc of site.allocations ?? []) {
        const unitKey = (alloc.unit || "gpu_node_hours").trim().toLowerCase();
        const entry = unitTotals.get(unitKey) ?? {
          used: 0,
          allocated: 0,
          balance: 0,
          hasAlloc: false,
          hasBal: false,
        };
        if (
          typeof alloc.used_hours === "number" &&
          typeof alloc.allocated_hours === "number" &&
          alloc.allocated_hours > 0
        ) {
          entry.used += alloc.used_hours;
          entry.allocated += alloc.allocated_hours;
          entry.hasAlloc = true;
        }
        if (typeof alloc.balance_hours === "number") {
          entry.balance += alloc.balance_hours;
          entry.hasBal = true;
        }
        unitTotals.set(unitKey, entry);
      }
    }

    const distinctUnits = Array.from(unitTotals.keys());
    const hasMixedUnits = distinctUnits.length > 1;
    const singleUnit = distinctUnits.length === 1 ? distinctUnits[0] : null;
    const singleTotals = singleUnit ? unitTotals.get(singleUnit) : undefined;

    const totalUsed = singleTotals?.used ?? 0;
    const totalAllocated = singleTotals?.allocated ?? 0;
    const totalBalance = singleTotals?.balance ?? 0;
    const hasAllocationMetrics = !hasMixedUnits && Boolean(singleTotals?.hasAlloc);
    const hasBalanceMetrics = !hasMixedUnits && Boolean(singleTotals?.hasBal);

    const aggregateUtilization =
      hasAllocationMetrics && totalAllocated > 0
        ? (totalUsed / totalAllocated) * 100
        : null;

    return {
      totalSites: sites.length,
      upCount,
      incidentCount,
      activeOps,
      totalUsed,
      totalAllocated,
      totalBalance,
      hasAllocationMetrics,
      hasBalanceMetrics,
      aggregateUtilization,
      hasMixedUnits,
      singleUnit,
      distinctUnits,
    };
  }, [sites]);

  return (
    <div className="space-y-6" aria-busy={loading || refreshing}>
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-[11px] font-semibold uppercase tracking-[0.12em] text-iri-700">
            Facility Operations · View 1
          </p>
          <h2 className="mt-1 text-2xl font-semibold tracking-tight text-obsidian-950">
            Cross-Facility Overview
          </h2>
          <p className="mt-1 max-w-2xl text-sm text-slate-600">
            Live DOE IRI Facility API v2 resource status, incident advisories,
            and compute allocation posture across registered HPC facilities.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {lastSyncedAt ? (
            <span className="cfo-tabular font-mono text-xs text-slate-500">
              Synced {formatUtcTimestamp(lastSyncedAt)}
            </span>
          ) : null}
          <button
            type="button"
            onClick={() => void loadSites(true)}
            disabled={loading || refreshing}
            className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 shadow-sm transition-colors hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            <RefreshIcon spinning={refreshing} />
            <span>{refreshing ? "Refreshing…" : "Refresh"}</span>
          </button>
        </div>
      </div>

      {error && sites.length > 0 ? (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-amber-200 bg-amber-50 px-4 py-3 text-xs text-amber-900"
        >
          <span>
            Refresh failed ({error}). Showing last observed facility snapshot.
          </span>
          <button
            type="button"
            onClick={() => void loadSites(true)}
            className="rounded-md border border-amber-300 bg-white px-2.5 py-1 font-semibold text-amber-900 hover:bg-amber-100"
          >
            Retry
          </button>
        </div>
      ) : null}

      {loading ? (
        <OverviewSkeleton />
      ) : error && sites.length === 0 ? (
        <section
          role="alert"
          className="rounded-xl border border-rose-200 bg-white p-6 shadow-panel"
        >
          <p className="text-xs font-semibold uppercase tracking-[0.08em] text-rose-700">
            Workbench API Unavailable
          </p>
          <h3 className="mt-1 text-base font-semibold text-obsidian-950">
            Unable to retrieve facility snapshots
          </h3>
          <p className="mt-1.5 font-mono text-xs text-slate-600">{error}</p>
          <div className="mt-4">
            <button
              type="button"
              onClick={() => void loadSites(true)}
              className="inline-flex items-center gap-2 rounded-lg bg-obsidian-900 px-4 py-2 text-xs font-semibold text-white transition-colors hover:bg-obsidian-800"
            >
              Retry connection
            </button>
          </div>
        </section>
      ) : sites.length === 0 ? (
        <section className="rounded-xl border border-dashed border-slate-300 bg-white p-8 text-center shadow-panel">
          <h3 className="text-base font-semibold text-obsidian-950">
            No DOE facilities registered
          </h3>
          <p className="mx-auto mt-1.5 max-w-md text-sm text-slate-600">
            Configure site profiles via{" "}
            <code className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-xs text-obsidian-900">
              CFO_SITE_CONFIG
            </code>{" "}
            or launch with{" "}
            <code className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-xs text-obsidian-900">
              --offline-mock
            </code>{" "}
            to inspect Perlmutter and Frontier telemetry.
          </p>
          <div className="mt-4">
            <button
              type="button"
              onClick={() => void loadSites(true)}
              className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 hover:bg-slate-50"
            >
              Refresh sites
            </button>
          </div>
        </section>
      ) : (
        <>
          <section
            aria-label="Fleet telemetry summary"
            className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4"
          >
            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Facilities Operational
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {fleetSummary.upCount}
                <span className="text-base font-normal text-slate-400">
                  {" "}
                  / {fleetSummary.totalSites}
                </span>
              </p>
              <p className="mt-1 text-xs text-slate-500">
                {fleetSummary.incidentCount === 0
                  ? "All sites clear of advisories"
                  : `${fleetSummary.incidentCount} active ${
                      fleetSummary.incidentCount === 1
                        ? "incident"
                        : "incidents"
                    }`}
              </p>
            </div>

            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Remaining Balance
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {fleetSummary.hasMixedUnits
                  ? "Mixed units"
                  : fleetSummary.hasBalanceMetrics
                    ? formatHours(fleetSummary.totalBalance)
                    : "—"}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                {fleetSummary.hasMixedUnits
                  ? `${fleetSummary.distinctUnits.length} unit types — inspect per-site cards`
                  : fleetSummary.singleUnit
                    ? `${formatUnit(fleetSummary.singleUnit)} available across sites`
                    : "No allocation balance reported"}
              </p>
            </div>

            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Aggregate Allocation Burn
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {fleetSummary.hasMixedUnits
                  ? "Per-site"
                  : fleetSummary.aggregateUtilization !== null
                    ? `${fleetSummary.aggregateUtilization.toFixed(1)}%`
                    : "—"}
              </p>
              <p className="cfo-tabular mt-1 font-mono text-xs text-slate-500">
                {fleetSummary.hasMixedUnits
                  ? "Incompatible units not summed"
                  : fleetSummary.hasAllocationMetrics
                    ? `${formatHours(fleetSummary.totalUsed)} / ${formatHours(fleetSummary.totalAllocated)} ${
                        fleetSummary.singleUnit
                          ? formatUnit(fleetSummary.singleUnit)
                          : "hrs"
                      }`
                    : "No active allocation totals"}
              </p>
            </div>

            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Active Operations
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {fleetSummary.activeOps}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Tracked via IRI v2 control plane
              </p>
            </div>
          </section>

          <section
            aria-label="Registered facilities"
            className="grid grid-cols-1 gap-6 xl:grid-cols-2"
          >
            {sites.map((site) => (
              <SiteCard key={site.profile.site_id} site={site} />
            ))}
          </section>
        </>
      )}
    </div>
  );
}
