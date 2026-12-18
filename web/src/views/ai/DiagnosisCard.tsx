import type {
  DiagnoseLogsResponse,
  LogSeverity,
  OperationRecord,
  ProposeOptimizationResponse,
} from "../../api/types";

const ERROR_CLASS_STYLES: Record<string, string> = {
  GPU_OOM: "border-rose-300 bg-rose-100 text-rose-900",
  WALLTIME_LIMIT: "border-amber-300 bg-amber-100 text-amber-900",
  SOLVER_NONCONVERGENCE: "border-purple-300 bg-purple-100 text-purple-900",
  MPI_COMM_ERROR: "border-orange-300 bg-orange-100 text-orange-900",
  UNKNOWN: "border-slate-300 bg-slate-100 text-slate-800",
};

const SEVERITY_STYLES: Record<LogSeverity, string> = {
  fatal: "border-rose-300 bg-rose-50 text-rose-800",
  error: "border-rose-200 bg-rose-50 text-rose-700",
  warn: "border-amber-200 bg-amber-50 text-amber-800",
  info: "border-sky-200 bg-sky-50 text-sky-800",
};

const HIGHLIGHT_RE =
  /(out of memory|cuda|hipError|TIME LIMIT|CANCELLED|converge|NaN|PMI_Abort|NCCL|libfabric|OFI|MPICH|ERROR|FATAL)/i;

export function extractBaselineParams(operation: OperationRecord): Record<string, unknown> {
  const spec = operation.plan?.spec;
  const meta = spec?.metadata ?? {};
  const resources = spec?.resources;
  const extracted: Record<string, unknown> = {};

  if (resources) {
    extracted.nodes = resources.nodes;
    extracted.gpus_per_node = resources.gpus_per_node;
    extracted.walltime_minutes = resources.walltime_minutes;
    extracted.queue_or_qos = resources.queue_or_qos;
    extracted.account = resources.account;
  }

  for (const key of [
    "code_name",
    "lattice_volume",
    "ogeom",
    "rhs_batch",
    "precision",
    "walltime_minutes",
    "nodes",
    "gpus_per_node",
    "queue_or_qos",
    "account",
  ]) {
    if (key in meta && meta[key] !== undefined && meta[key] !== null) {
      extracted[key] = meta[key];
    }
  }

  const nested = meta.params_used ?? meta.params;
  if (nested && typeof nested === "object" && !Array.isArray(nested)) {
    for (const [k, v] of Object.entries(nested as Record<string, unknown>)) {
      if (v !== undefined && v !== null) {
        extracted[k] = v;
      }
    }
  }
  return extracted;
}

export function buildRetryRequestParams(operation: OperationRecord, patch: Record<string, unknown>) {
  const baseParams: Record<string, unknown> = { ...extractBaselineParams(operation) };
  delete baseParams.inject_failure;
  const meta = operation.plan?.spec.metadata ?? {};
  const codeName =
    (typeof patch.code_name === "string" && patch.code_name) ||
    (typeof baseParams.code_name === "string" && baseParams.code_name) ||
    (typeof meta.code_name === "string" && meta.code_name) ||
    (typeof operation.result_summary?.code_name === "string" && operation.result_summary.code_name) ||
    "grid";
  return { codeName, candidateParams: { ...baseParams, ...patch } };
}

function formatJsonValue(value: unknown): string {
  if (value === undefined) return "undefined";
  return JSON.stringify(value);
}

export function DiagnosisCard({
  operation,
  diagnosisResponse,
  loading,
  error,
  proposing,
  proposeError,
  proposedResult,
  onCreateRetryPlan,
  onRetryDiagnosis,
}: {
  operation: OperationRecord | null;
  diagnosisResponse: DiagnoseLogsResponse | null;
  loading: boolean;
  error: string | null;
  proposing: boolean;
  proposeError: string | null;
  proposedResult: ProposeOptimizationResponse | null;
  onCreateRetryPlan: () => Promise<void> | void;
  onRetryDiagnosis: () => void;
}) {
  const diagnosis = diagnosisResponse?.diagnosis ?? null;
  const historicalMatches = diagnosisResponse?.historical_matches ?? [];
  const suggestedPatch =
    diagnosisResponse && Object.keys(diagnosisResponse.suggested_patch ?? {}).length > 0
      ? diagnosisResponse.suggested_patch
      : (diagnosis?.suggested_patch ?? {});
  const patchEntries = Object.entries(suggestedPatch);
  const baselineParams = operation ? extractBaselineParams(operation) : {};
  const excerptLines = diagnosis?.excerpt ? diagnosis.excerpt.split("\n") : [];

  const errorClassBadge =
    diagnosis && diagnosis.error_class in ERROR_CLASS_STYLES
      ? ERROR_CLASS_STYLES[diagnosis.error_class]
      : ERROR_CLASS_STYLES.UNKNOWN;

  return (
    <section
      role="region"
      aria-label="Log Diagnosis Card"
      className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-200/80 px-5 py-4">
        <div>
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
              Deterministic Log Diagnosis
            </h3>
            {diagnosis ? (
              <>
                <span className={`inline-flex items-center rounded-md border px-2 py-0.5 font-mono text-xs font-bold tracking-wide ${errorClassBadge}`}>
                  {diagnosis.error_class}
                </span>
                <span className={`inline-flex items-center rounded-full border px-2 py-0.5 font-mono text-[10px] font-semibold uppercase ${SEVERITY_STYLES[diagnosis.severity]}`}>
                  {diagnosis.severity} · {diagnosis.stream}
                </span>
              </>
            ) : null}
          </div>
          <p className="mt-0.5 font-mono text-xs text-slate-500">
            {operation
              ? `Operation ${operation.operation_id} · ${operation.site_id} · ${operation.pack_name}`
              : "Select an operation to inspect failure logs and historical fixes."}
          </p>
        </div>

        <button
          type="button"
          disabled={!operation || patchEntries.length === 0 || proposing || loading}
          onClick={() => void onCreateRetryPlan()}
          className="inline-flex items-center rounded-lg bg-obsidian-900 px-3.5 py-2 text-xs font-semibold text-white shadow-sm transition-colors hover:bg-obsidian-800 disabled:cursor-not-allowed disabled:bg-slate-300 disabled:text-slate-600"
        >
          {proposing ? "Creating Retry Plan…" : "Create Patched Retry Plan"}
        </button>
      </div>

      <div className="space-y-4 p-5">
        {loading ? (
          <div role="status" aria-label="Running log diagnosis" className="space-y-3">
            <div className="h-14 animate-pulse rounded-lg bg-slate-100" />
            <div className="h-28 animate-pulse rounded-lg bg-slate-100" />
          </div>
        ) : error ? (
          <div role="alert" className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-900">
            <span>Log diagnosis failed: {error}</span>
            <button type="button" onClick={onRetryDiagnosis} className="rounded-md border border-rose-300 bg-white px-2.5 py-1 font-semibold text-rose-900 hover:bg-rose-100">
              Retry
            </button>
          </div>
        ) : !diagnosis ? (
          <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-4 py-5 text-xs text-slate-600">
            No error trace classified for{" "}
            <code className="font-mono text-obsidian-900">{operation?.operation_id ?? "selected run"}</code>.
            Select a <code className="font-mono">FAILED</code> or <code className="font-mono">TIMEOUT</code>{" "}
            operation to inspect stderr diagnostics and generate a patched retry plan.
          </div>
        ) : (
          <>
            <div className="rounded-lg border border-slate-200 bg-slate-50/80 p-3.5 text-xs">
              <p className="font-semibold text-obsidian-950">{diagnosis.summary}</p>
              <p className="mt-1 text-slate-600">
                <span className="font-semibold text-iri-700">Recommended remediation: </span>
                {diagnosis.suggested_fix}
              </p>
            </div>

            <div>
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Highlighted {diagnosis.stream} Excerpt
              </p>
              <pre
                aria-label="Highlighted stderr excerpt"
                className="mt-1.5 max-h-52 overflow-auto rounded-lg border border-obsidian-800 bg-obsidian-950 p-3.5 font-mono text-[11px] leading-relaxed text-slate-200"
              >
                <code>
                  {excerptLines.map((line, idx) => {
                    const matched = HIGHLIGHT_RE.test(line);
                    return (
                      <span
                        key={`${idx}-${line.slice(0, 16)}`}
                        className={`block px-2 py-0.5 ${
                          matched
                            ? "rounded border-l-2 border-rose-400 bg-rose-500/20 font-semibold text-rose-100"
                            : "text-slate-300"
                        }`}
                      >
                        {line || " "}
                      </span>
                    );
                  })}
                </code>
              </pre>
            </div>

            <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
              <div className="rounded-lg border border-slate-200 bg-slate-50/60 p-3.5">
                <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                  Proposed Parameter Patch Diff
                </p>
                {patchEntries.length > 0 ? (
                  <>
                    <ul className="mt-2 space-y-1.5 font-mono text-[11px]">
                      {patchEntries.map(([key, nextVal]) => (
                        <li key={key} className="flex flex-wrap items-center justify-between gap-2 rounded border border-slate-200 bg-white px-2.5 py-1.5">
                          <span className="font-semibold text-obsidian-900">{key}</span>
                          <span>
                            {key in baselineParams ? (
                              <span className="mr-1.5 text-rose-600 line-through">
                                {formatJsonValue(baselineParams[key])}
                              </span>
                            ) : null}
                            <span className="font-semibold text-emerald-700">
                              → {formatJsonValue(nextVal)}
                            </span>
                          </span>
                        </li>
                      ))}
                    </ul>
                    <pre className="mt-2 overflow-x-auto rounded bg-obsidian-900 p-2.5 font-mono text-[11px] text-sky-200">
                      {JSON.stringify(suggestedPatch, null, 2)}
                    </pre>
                  </>
                ) : (
                  <p className="mt-2 text-xs text-slate-500">No automated parameter patch suggested.</p>
                )}
              </div>

              <div className="rounded-lg border border-slate-200 bg-slate-50/60 p-3.5">
                <div className="flex items-center justify-between">
                  <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                    Matched Historical Fixes
                  </p>
                  <span className="cfo-tabular font-mono text-[11px] text-slate-500">
                    {historicalMatches.length} {historicalMatches.length === 1 ? "match" : "matches"}
                  </span>
                </div>
                {historicalMatches.length > 0 ? (
                  <ul className="mt-2 space-y-2">
                    {historicalMatches.map((item) => (
                      <li key={item.log_id} className="rounded-md border border-slate-200 bg-white p-2.5 text-xs">
                        <div className="flex flex-wrap items-center justify-between gap-1 font-mono text-[10px] text-slate-500">
                          <span className="font-semibold text-obsidian-900">{item.error_class}</span>
                          <span>{item.site_id} · {item.operation_id}</span>
                        </div>
                        <p className="mt-1 font-medium text-obsidian-900">{item.summary}</p>
                        <p className="mt-0.5 text-[11px] text-slate-600">{item.suggested_fix}</p>
                      </li>
                    ))}
                  </ul>
                ) : (
                  <p className="mt-2 text-xs text-slate-500">
                    No prior catalog incidents matched this failure signature.
                  </p>
                )}
              </div>
            </div>
          </>
        )}

        {proposeError ? (
          <div role="alert" className="rounded-lg border border-rose-200 bg-rose-50 px-3.5 py-2.5 text-xs text-rose-900">
            <span className="font-semibold">Failed to create patched retry plan: </span>
            <span className="font-mono">{proposeError}</span>
          </div>
        ) : null}

        {proposedResult ? (
          <div role="status" className="rounded-lg border border-emerald-200 bg-emerald-50 p-3.5 text-xs text-emerald-950">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="font-semibold text-emerald-900">
                Patched Retry Plan Created ({proposedResult.operation.state})
              </p>
              <span className="rounded border border-emerald-300 bg-white px-2 py-0.5 font-mono text-[11px] font-semibold text-emerald-800">
                {proposedResult.plan.plan_id}
              </span>
            </div>
            <p className="mt-1 font-mono text-[11px] text-emerald-800">
              Operation: {proposedResult.operation.operation_id} · Site: {proposedResult.plan.site_id}
              {proposedResult.rollback_version !== null
                ? ` · Rollback defaults v${proposedResult.rollback_version}`
                : ""}
            </p>
            {Object.keys(proposedResult.diff).length > 0 ? (
              <div className="mt-2 flex flex-wrap gap-1.5 font-mono text-[11px]">
                {Object.entries(proposedResult.diff).map(([key, change]) => (
                  <span key={key} className="rounded border border-emerald-200 bg-white px-2 py-0.5 text-emerald-900">
                    {key}: {formatJsonValue(change.before)} → {formatJsonValue(change.after)}
                  </span>
                ))}
              </div>
            ) : null}
          </div>
        ) : null}
      </div>
    </section>
  );
}
