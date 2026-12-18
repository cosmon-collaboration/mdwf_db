import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ApiError,
  diagnoseLogs,
  fetchEvents,
  fetchOperations,
  proposeOptimization,
} from "../api/client";
import type {
  DiagnoseLogsResponse,
  EventRecord,
  OperationRecord,
  ProposeOptimizationResponse,
} from "../api/types";
import { ActivityFeed, type EventSourceFilter } from "./ai/ActivityFeed";
import { buildRetryRequestParams, DiagnosisCard } from "./ai/DiagnosisCard";
import { ValidationScorecard } from "./ai/ValidationScorecard";
import { JobStateBadge } from "./jobs/JobDisplay";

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

function pickInitialOperationId(operations: OperationRecord[]): string | null {
  return (
    operations.find((op) => op.state === "FAILED" || op.state === "TIMEOUT")?.operation_id ??
    operations.find((op) => op.validation !== null)?.operation_id ??
    operations[0]?.operation_id ??
    null
  );
}

export function AIDiagnosis() {
  const [operations, setOperations] = useState<OperationRecord[]>([]);
  const [selectedOpId, setSelectedOpId] = useState<string | null>(null);
  const [opsLoading, setOpsLoading] = useState(true);
  const [opsError, setOpsError] = useState<string | null>(null);

  const [diagnosisResponse, setDiagnosisResponse] = useState<DiagnoseLogsResponse | null>(null);
  const [diagnosisLoading, setDiagnosisLoading] = useState(false);
  const [diagnosisError, setDiagnosisError] = useState<string | null>(null);
  const [diagnosisReloadKey, setDiagnosisReloadKey] = useState(0);

  const [proposing, setProposing] = useState(false);
  const [proposeError, setProposeError] = useState<string | null>(null);
  const [proposedResult, setProposedResult] = useState<ProposeOptimizationResponse | null>(null);

  const [events, setEvents] = useState<EventRecord[]>([]);
  const [sourceFilter, setSourceFilter] = useState<EventSourceFilter>("all");
  const [eventsLoading, setEventsLoading] = useState(true);
  const [eventsRefreshing, setEventsRefreshing] = useState(false);
  const [eventsError, setEventsError] = useState<string | null>(null);
  const [refreshingAll, setRefreshingAll] = useState(false);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);

  const opsAbortRef = useRef<AbortController | null>(null);
  const eventsAbortRef = useRef<AbortController | null>(null);
  const diagAbortRef = useRef<AbortController | null>(null);
  const hasEventsLoadedRef = useRef(false);

  const loadEvents = useCallback(async (source: EventSourceFilter, isRefresh: boolean) => {
    eventsAbortRef.current?.abort();
    const controller = new AbortController();
    eventsAbortRef.current = controller;
    if (isRefresh || hasEventsLoadedRef.current) setEventsRefreshing(true);
    else setEventsLoading(true);
    setEventsError(null);
    try {
      const payload = await fetchEvents(source === "all" ? undefined : { source }, controller.signal);
      setEvents(Array.isArray(payload.events) ? payload.events : []);
      hasEventsLoadedRef.current = true;
    } catch (err: unknown) {
      if (!isAbortError(err)) setEventsError(errorText(err, "Unable to load telemetry events."));
    } finally {
      if (eventsAbortRef.current === controller) {
        setEventsLoading(false);
        setEventsRefreshing(false);
      }
    }
  }, []);

  const loadOperations = useCallback(async (isRefresh: boolean) => {
    opsAbortRef.current?.abort();
    const controller = new AbortController();
    opsAbortRef.current = controller;
    if (!isRefresh) setOpsLoading(true);
    setOpsError(null);
    try {
      const payload = await fetchOperations(undefined, controller.signal);
      const list = Array.isArray(payload.operations) ? payload.operations : [];
      setOperations(list);
      setSelectedOpId((prev) =>
        prev && list.some((op) => op.operation_id === prev) ? prev : pickInitialOperationId(list),
      );
      setLastSyncedAt(new Date().toISOString());
    } catch (err: unknown) {
      if (!isAbortError(err)) setOpsError(errorText(err, "Unable to load operations for diagnosis."));
    } finally {
      if (opsAbortRef.current === controller) setOpsLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadOperations(false);
    void loadEvents("all", false);
    return () => {
      opsAbortRef.current?.abort();
      eventsAbortRef.current?.abort();
      diagAbortRef.current?.abort();
    };
  }, [loadOperations, loadEvents]);

  useEffect(() => {
    diagAbortRef.current?.abort();
    setProposedResult(null);
    setProposeError(null);
    if (!selectedOpId) {
      setDiagnosisResponse(null);
      setDiagnosisError(null);
      setDiagnosisLoading(false);
      return;
    }
    const controller = new AbortController();
    diagAbortRef.current = controller;
    setDiagnosisLoading(true);
    setDiagnosisError(null);
    diagnoseLogs({ operation_id: selectedOpId }, controller.signal)
      .then((res) => { if (diagAbortRef.current === controller) setDiagnosisResponse(res); })
      .catch((err: unknown) => {
        if (!isAbortError(err) && diagAbortRef.current === controller) {
          setDiagnosisResponse(null);
          setDiagnosisError(errorText(err, "Unable to diagnose logs for this operation."));
        }
      })
      .finally(() => { if (diagAbortRef.current === controller) setDiagnosisLoading(false); });
    return () => controller.abort();
  }, [selectedOpId, diagnosisReloadKey]);

  const selectedOperation = useMemo(
    () => operations.find((op) => op.operation_id === selectedOpId) ?? null,
    [operations, selectedOpId],
  );
  const knownOperationIds = useMemo(() => new Set(operations.map((op) => op.operation_id)), [operations]);

  const kpiCards = useMemo(() => {
    const failed = operations.filter((op) => op.state === "FAILED" || op.state === "TIMEOUT").length;
    const validated = operations.filter((op) => op.validation?.passed === true).length;
    const mcpCount = events.filter((e) => e.source === "mcp").length;
    const spoolCount = events.filter((e) => e.source === "spool").length;
    return [
      { label: "Inspectable Operations", value: String(operations.length), sub: "Selectable runs across facilities" },
      { label: "Failures / Timeouts", value: String(failed), sub: "Ready for deterministic diagnosis" },
      { label: "Validated Passed", value: String(validated), sub: "Passed ValidationEngine gates" },
      { label: "Telemetry Events", value: String(events.length), sub: `${mcpCount} MCP · ${spoolCount} spool` },
    ];
  }, [operations, events]);

  const handleSourceChange = (nextSource: EventSourceFilter) => {
    setSourceFilter(nextSource);
    void loadEvents(nextSource, true);
  };

  const handleRefreshAll = async () => {
    setRefreshingAll(true);
    await Promise.all([loadOperations(true), loadEvents(sourceFilter, true)]);
    if (selectedOpId) setDiagnosisReloadKey((k) => k + 1);
    setRefreshingAll(false);
  };

  const handleCreateRetryPlan = async () => {
    if (!selectedOperation || !diagnosisResponse) return;
    const patch =
      Object.keys(diagnosisResponse.suggested_patch ?? {}).length > 0
        ? diagnosisResponse.suggested_patch
        : (diagnosisResponse.diagnosis?.suggested_patch ?? {});
    if (Object.keys(patch).length === 0) return;

    const { codeName, candidateParams } = buildRetryRequestParams(selectedOperation, patch);
    const errClass = diagnosisResponse.diagnosis?.error_class ?? "DIAGNOSED";
    const fixNote = diagnosisResponse.diagnosis?.suggested_fix || "Apply diagnosed retry patch";

    setProposing(true);
    setProposeError(null);
    try {
      const result = await proposeOptimization({
        scope_key: `${selectedOperation.pack_name}:${selectedOperation.site_id}:${codeName}`,
        site_id: selectedOperation.site_id,
        pack_name: selectedOperation.pack_name,
        candidate_params: candidateParams,
        rationale: `${errClass} remediation for ${selectedOperation.operation_id}: ${fixNote}`,
        base_operation_id: selectedOperation.operation_id,
      });
      setProposedResult(result);
      setOperations((prev) =>
        prev.some((op) => op.operation_id === result.operation.operation_id)
          ? prev.map((op) => (op.operation_id === result.operation.operation_id ? result.operation : op))
          : [result.operation, ...prev],
      );
    } catch (err: unknown) {
      setProposeError(errorText(err, "Unable to propose patched retry plan."));
    } finally {
      setProposing(false);
    }
  };

  return (
    <div className="space-y-6" aria-busy={opsLoading || refreshingAll}>
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-[11px] font-semibold uppercase tracking-[0.12em] text-iri-700">
            AI Operations &amp; Validation · View 4
          </p>
          <h2 className="mt-1 text-2xl font-semibold tracking-tight text-obsidian-950">
            AI Diagnosis &amp; Validation Studio
          </h2>
          <p className="mt-1 max-w-2xl text-sm text-slate-600">
            Inspect deterministic USQCD failure classifications, review physics validation scorecards,
            create patched retry plans, and monitor live MCP and spool telemetry.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-3">
          {lastSyncedAt ? <span className="cfo-tabular font-mono text-xs text-slate-500">Synced {formatUtc(lastSyncedAt)}</span> : null}
          <button type="button" onClick={() => void handleRefreshAll()} disabled={opsLoading || refreshingAll} className="rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 shadow-sm hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60">
            {refreshingAll ? "Refreshing…" : "Refresh"}
          </button>
        </div>
      </div>

      <section aria-label="AI Studio summary" className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {kpiCards.map((card) => (
          <div key={card.label} className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
            <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">{card.label}</p>
            <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">{card.value}</p>
            <p className="mt-1 text-xs text-slate-500">{card.sub}</p>
          </div>
        ))}
      </section>

      <section role="region" aria-label="Operation Selector" className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
        {opsError ? (
          <div role="alert" className="flex flex-wrap items-center justify-between gap-3 text-xs text-rose-900">
            <span>Unable to load operations: {opsError}</span>
            <button type="button" onClick={() => void loadOperations(false)} className="rounded border border-rose-300 bg-white px-2.5 py-1 font-semibold text-rose-900 hover:bg-rose-50">Retry</button>
          </div>
        ) : operations.length === 0 && !opsLoading ? (
          <p className="text-xs text-slate-600">No operations available to inspect yet.</p>
        ) : (
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2.5">
              <label htmlFor="ai-operation-select" className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Inspect Operation
              </label>
              <select id="ai-operation-select" aria-label="Inspect operation" value={selectedOpId ?? ""} onChange={(e) => setSelectedOpId(e.target.value || null)} className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none">
                {operations.map((op) => (
                  <option key={op.operation_id} value={op.operation_id}>
                    {op.operation_id} ({op.state} · {op.site_id})
                  </option>
                ))}
              </select>
              {selectedOperation ? <JobStateBadge state={selectedOperation.state} /> : null}
            </div>
            <div className="flex flex-wrap gap-1.5">
              {operations.slice(0, 6).map((op) => (
                <button key={op.operation_id} type="button" aria-pressed={op.operation_id === selectedOpId} onClick={() => setSelectedOpId(op.operation_id)} className={`rounded-md border px-2 py-1 font-mono text-[11px] transition-colors ${op.operation_id === selectedOpId ? "border-iri-600 bg-iri-50 font-semibold text-iri-700" : "border-slate-200 bg-slate-50 text-slate-700 hover:bg-white"}`}>
                  {op.operation_id}
                </button>
              ))}
            </div>
          </div>
        )}
      </section>

      <div className="grid grid-cols-1 gap-6 xl:grid-cols-12">
        <div className="space-y-6 xl:col-span-7">
          <DiagnosisCard
            operation={selectedOperation}
            diagnosisResponse={diagnosisResponse}
            loading={diagnosisLoading}
            error={diagnosisError}
            proposing={proposing}
            proposeError={proposeError}
            proposedResult={proposedResult}
            onCreateRetryPlan={handleCreateRetryPlan}
            onRetryDiagnosis={() => setDiagnosisReloadKey((k) => k + 1)}
          />
          <ValidationScorecard operationId={selectedOperation?.operation_id ?? null} validation={selectedOperation?.validation ?? null} />
        </div>
        <div className="xl:col-span-5">
          <ActivityFeed
            events={events}
            sourceFilter={sourceFilter}
            loading={eventsLoading}
            refreshing={eventsRefreshing}
            error={eventsError}
            knownOperationIds={knownOperationIds}
            onSourceChange={handleSourceChange}
            onRefresh={() => void loadEvents(sourceFilter, true)}
            onSelectOperation={(opId) => setSelectedOpId(opId)}
          />
        </div>
      </div>
    </div>
  );
}
