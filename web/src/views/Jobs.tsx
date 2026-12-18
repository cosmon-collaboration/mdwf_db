import {
  type FormEvent,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import {
  ApiError,
  fetchDatasets,
  fetchOperations,
  planJob,
  submitJob,
  syncOperation,
} from "../api/client";
import type {
  DatasetRecord,
  DatasetVisibility,
  JobPlan,
  JobState,
  OperationRecord,
  StageItemKind,
} from "../api/types";

const KNOWN_SITES = ["nersc-perlmutter", "olcf-frontier-sim"] as const;

const ALL_JOB_STATES: readonly JobState[] = [
  "PLANNED",
  "PENDING",
  "QUEUED",
  "RUNNING",
  "COMPLETING",
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "TIMEOUT",
  "UNKNOWN",
];

const ACTIVE_FLIGHT_STATES = new Set<JobState>([
  "PENDING",
  "QUEUED",
  "RUNNING",
  "COMPLETING",
]);

interface StatePresentation {
  badgeClass: string;
  dotClass: string;
  pulse?: boolean;
}

const JOB_STATE_STYLES: Record<JobState, StatePresentation> = {
  PLANNED: {
    badgeClass: "border-iri-200 bg-iri-50 text-iri-700",
    dotClass: "bg-iri-600",
  },
  PENDING: {
    badgeClass: "border-amber-200 bg-amber-50 text-amber-800",
    dotClass: "bg-amber-500",
  },
  QUEUED: {
    badgeClass: "border-amber-200 bg-amber-50 text-amber-800",
    dotClass: "bg-amber-500",
  },
  RUNNING: {
    badgeClass: "border-sky-200 bg-sky-50 text-sky-800",
    dotClass: "bg-sky-500",
    pulse: true,
  },
  COMPLETING: {
    badgeClass: "border-sky-200 bg-sky-50 text-sky-800",
    dotClass: "bg-sky-500",
    pulse: true,
  },
  COMPLETED: {
    badgeClass: "border-emerald-200 bg-emerald-50 text-emerald-800",
    dotClass: "bg-emerald-500",
  },
  FAILED: {
    badgeClass: "border-rose-200 bg-rose-50 text-rose-800",
    dotClass: "bg-rose-500",
  },
  TIMEOUT: {
    badgeClass: "border-rose-200 bg-rose-50 text-rose-800",
    dotClass: "bg-rose-500",
  },
  CANCELLED: {
    badgeClass: "border-slate-300 bg-slate-100 text-slate-700",
    dotClass: "bg-slate-400",
  },
  UNKNOWN: {
    badgeClass: "border-slate-300 bg-slate-100 text-slate-700",
    dotClass: "bg-slate-400",
  },
};

const VISIBILITY_STYLES: Record<DatasetVisibility, string> = {
  private: "border-slate-300 bg-slate-100 text-slate-700",
  collaboration: "border-iri-200 bg-iri-50 text-iri-700",
  public: "border-emerald-200 bg-emerald-50 text-emerald-800",
};

const STAGE_KIND_STYLES: Record<StageItemKind, string> = {
  script: "border-iri-200 bg-iri-50 text-iri-700",
  input: "border-amber-200 bg-amber-50 text-amber-800",
  manifest: "border-emerald-200 bg-emerald-50 text-emerald-800",
  source: "border-slate-200 bg-slate-100 text-slate-700",
};

interface SitePlanPreset {
  gpus_per_node: number;
  queue_or_qos: string;
  account: string;
}

const SITE_PLAN_PRESETS: Record<string, SitePlanPreset> = {
  "nersc-perlmutter": {
    gpus_per_node: 4,
    queue_or_qos: "regular",
    account: "m2986_g",
  },
  "olcf-frontier-sim": {
    gpus_per_node: 8,
    queue_or_qos: "batch",
    account: "lgt104",
  },
};

interface DryRunFormState {
  site_id: string;
  pack_name: string;
  code_name: "grid" | "quda" | "wit";
  lattice_volume: string;
  ogeom: string;
  nodes: number;
  gpus_per_node: number;
  walltime_minutes: number;
  queue_or_qos: string;
  account: string;
  precision: "mixed" | "double";
  rhs_batch: number;
  dataset_id: string;
}

const INITIAL_DRY_RUN_FORM: DryRunFormState = {
  site_id: "nersc-perlmutter",
  pack_name: "usqcd-benchmark",
  code_name: "grid",
  lattice_volume: "24.24.24.64",
  ogeom: "1.2.2.4",
  nodes: 2,
  gpus_per_node: 4,
  walltime_minutes: 30,
  queue_or_qos: "regular",
  account: "m2986_g",
  precision: "mixed",
  rhs_batch: 8,
  dataset_id: "",
};

function isAbortError(err: unknown): boolean {
  return (
    (err instanceof DOMException || err instanceof Error) &&
    err.name === "AbortError"
  );
}

function extractErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof ApiError) {
    return err.message;
  }
  if (err instanceof Error && err.message.length > 0) {
    return err.message;
  }
  return fallback;
}

function formatUtcTimestamp(iso: string | null | undefined): string {
  if (!iso) return "—";
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  return `${parsed.toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function formatByteSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

function truncateToken(value: string, prefixLength = 12): string {
  if (value.length <= prefixLength + 1) {
    return value;
  }
  return `${value.slice(0, prefixLength)}…`;
}

function formatMetadataValue(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") {
    const trimmed = value.trim();
    return trimmed.length > 0 ? trimmed : null;
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  if (Array.isArray(value) && value.length > 0 && value.length <= 6) {
    const primitives = value.filter(
      (item) =>
        typeof item === "string" ||
        typeof item === "number" ||
        typeof item === "boolean",
    );
    if (primitives.length === value.length) {
      return primitives.join("×");
    }
  }
  return null;
}

function upsertOperationInList(
  existing: OperationRecord[],
  incoming: OperationRecord,
): OperationRecord[] {
  const index = existing.findIndex(
    (item) => item.operation_id === incoming.operation_id,
  );
  if (index === -1) {
    return [incoming, ...existing];
  }
  return existing.map((item) =>
    item.operation_id === incoming.operation_id ? incoming : item,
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

function JobStateBadge({ state }: { state: JobState }) {
  const style =
    state in JOB_STATE_STYLES ? JOB_STATE_STYLES[state] : JOB_STATE_STYLES.UNKNOWN;
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 font-mono text-[11px] font-semibold tracking-wide ${style.badgeClass}`}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${style.dotClass} ${
          style.pulse ? "animate-pulse" : ""
        }`}
        aria-hidden="true"
      />
      <span>{state}</span>
    </span>
  );
}

function JobsSkeleton() {
  return (
    <div
      role="status"
      aria-label="Loading cross-facility operations and datasets"
      data-testid="jobs-loading"
      className="space-y-6"
    >
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {[0, 1, 2, 3].map((slot) => (
          <div
            key={slot}
            className="h-24 animate-pulse rounded-xl border border-slate-200 bg-white p-4"
          >
            <div className="h-3 w-28 rounded bg-slate-200" />
            <div className="mt-4 h-7 w-20 rounded bg-slate-200" />
          </div>
        ))}
      </div>

      <div className="h-36 animate-pulse rounded-xl border border-slate-200 bg-white p-5">
        <div className="h-4 w-44 rounded bg-slate-200" />
        <div className="mt-4 h-16 rounded-lg bg-slate-100" />
      </div>

      <div className="h-64 animate-pulse rounded-xl border border-slate-200 bg-white p-5">
        <div className="h-4 w-52 rounded bg-slate-200" />
        <div className="mt-4 space-y-3">
          {[0, 1, 2].map((row) => (
            <div key={row} className="h-10 rounded bg-slate-100" />
          ))}
        </div>
      </div>
    </div>
  );
}

function PlanInspectorDrawer({
  operation,
  plan,
  onClose,
  onRequestApprove,
  isSubmitting,
}: {
  operation: OperationRecord;
  plan: JobPlan;
  onClose: () => void;
  onRequestApprove: (operation: OperationRecord) => void;
  isSubmitting: boolean;
}) {
  const { spec, staging_plan: stagingPlan } = plan;
  const envEntries = Object.entries(spec.environment ?? {});
  const totalGpus = spec.resources.nodes * spec.resources.gpus_per_node;
  const commandPreview = [spec.executable, ...(spec.arguments ?? [])].join(" ");

  return (
    <section
      role="region"
      aria-label="Job Plan Inspector"
      className="rounded-xl border border-iri-200 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-200/90 bg-obsidian-950 px-5 py-4 text-slate-100 rounded-t-xl">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="rounded border border-sky-400/30 bg-sky-400/10 px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-sky-200">
              Plan Inspector
            </span>
            <JobStateBadge state={operation.state} />
            <span
              className={`inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-medium ${
                plan.compatibility_ok
                  ? "border-emerald-400/30 bg-emerald-400/10 text-emerald-200"
                  : "border-amber-400/40 bg-amber-400/15 text-amber-200"
              }`}
            >
              {plan.compatibility_ok ? "Compatibility OK" : "Compatibility Review"}
            </span>
          </div>
          <h3 className="mt-2 font-mono text-sm font-semibold text-white">
            {plan.plan_id}
          </h3>
          <p className="mt-0.5 font-mono text-xs text-slate-400">
            Operation {operation.operation_id} · {plan.site_id} · {plan.pack_name}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {operation.state === "PLANNED" ? (
            <button
              type="button"
              onClick={() => onRequestApprove(operation)}
              disabled={isSubmitting}
              className="inline-flex items-center rounded-lg bg-iri-600 px-3.5 py-2 text-xs font-semibold text-white shadow-sm transition-colors hover:bg-iri-700 disabled:cursor-not-allowed disabled:opacity-60"
            >
              Approve &amp; Submit
            </button>
          ) : null}
          <button
            type="button"
            onClick={onClose}
            className="inline-flex items-center rounded-lg border border-obsidian-700 bg-obsidian-900 px-3 py-2 text-xs font-medium text-slate-200 transition-colors hover:bg-obsidian-800"
          >
            Close
          </button>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 p-5 xl:grid-cols-2">
        <div className="space-y-4">
          <div className="flex items-center justify-between">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              CanonicalJobSpec
            </h4>
            <span className="font-mono text-[11px] text-slate-500">
              {spec.job_kind} · {spec.resource_id ?? "default resource"}
            </span>
          </div>

          <div className="rounded-lg border border-slate-200 bg-slate-50/90 p-3.5">
            <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Executable &amp; Arguments
            </p>
            <code className="mt-1.5 block overflow-x-auto whitespace-pre-wrap break-all font-mono text-xs text-obsidian-950">
              {commandPreview}
            </code>
          </div>

          <dl className="grid grid-cols-2 gap-3 rounded-lg border border-slate-200/90 bg-white p-3.5 text-xs sm:grid-cols-3">
            <div>
              <dt className="text-[11px] text-slate-500">Nodes</dt>
              <dd className="cfo-tabular mt-0.5 font-mono font-semibold text-obsidian-950">
                {spec.resources.nodes}
              </dd>
            </div>
            <div>
              <dt className="text-[11px] text-slate-500">GPUs / Node</dt>
              <dd className="cfo-tabular mt-0.5 font-mono font-semibold text-obsidian-950">
                {spec.resources.gpus_per_node}{" "}
                <span className="font-normal text-slate-500">
                  ({totalGpus} total)
                </span>
              </dd>
            </div>
            <div>
              <dt className="text-[11px] text-slate-500">CPUs / Task</dt>
              <dd className="cfo-tabular mt-0.5 font-mono font-semibold text-obsidian-950">
                {spec.resources.cpus_per_task}
              </dd>
            </div>
            <div>
              <dt className="text-[11px] text-slate-500">Walltime</dt>
              <dd className="cfo-tabular mt-0.5 font-mono font-semibold text-obsidian-950">
                {spec.resources.walltime_minutes} min
              </dd>
            </div>
            <div>
              <dt className="text-[11px] text-slate-500">Queue / QoS</dt>
              <dd className="mt-0.5 font-mono font-medium text-obsidian-900">
                {spec.resources.queue_or_qos}
              </dd>
            </div>
            <div>
              <dt className="text-[11px] text-slate-500">Account</dt>
              <dd className="mt-0.5 font-mono font-medium text-obsidian-900">
                {spec.resources.account}
              </dd>
            </div>
            {spec.resources.constraint ? (
              <div className="col-span-2 sm:col-span-3">
                <dt className="text-[11px] text-slate-500">Constraint</dt>
                <dd className="mt-0.5 font-mono text-obsidian-900">
                  {spec.resources.constraint}
                </dd>
              </div>
            ) : null}
          </dl>

          <dl className="space-y-2 rounded-lg border border-slate-200/90 bg-slate-50/70 p-3.5 text-xs">
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[110px_minmax(0,1fr)]">
              <dt className="text-slate-500">Working Dir</dt>
              <dd className="break-all font-mono text-obsidian-900">
                {spec.working_dir}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[110px_minmax(0,1fr)]">
              <dt className="text-slate-500">Spool Dir</dt>
              <dd className="break-all font-mono text-obsidian-900">
                {spec.spool_dir}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[110px_minmax(0,1fr)]">
              <dt className="text-slate-500">Stdout / Stderr</dt>
              <dd className="break-all font-mono text-slate-700">
                {spec.stdout_path} · {spec.stderr_path}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[110px_minmax(0,1fr)]">
              <dt className="text-slate-500">Idempotency</dt>
              <dd className="break-all font-mono text-obsidian-900">
                {plan.idempotency_key}
              </dd>
            </div>
          </dl>

          {envEntries.length > 0 ? (
            <div className="space-y-1.5">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Environment ({envEntries.length})
              </p>
              <div className="flex flex-wrap gap-1.5">
                {envEntries.map(([key, value]) => (
                  <span
                    key={key}
                    className="rounded border border-slate-200 bg-slate-50 px-2 py-0.5 font-mono text-[11px] text-slate-700"
                  >
                    {key}={value}
                  </span>
                ))}
              </div>
            </div>
          ) : null}
        </div>

        <div className="space-y-4">
          <div className="flex items-center justify-between">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              StagingPlan (IRI v2 Filesystem)
            </h4>
            <span className="cfo-tabular font-mono text-[11px] text-slate-500">
              {stagingPlan.small_files.length}{" "}
              {stagingPlan.small_files.length === 1 ? "file" : "files"}
            </span>
          </div>

          <div className="rounded-lg border border-slate-200/90 bg-slate-50/70 p-3.5 text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="inline-flex items-center rounded bg-obsidian-900 px-2 py-0.5 font-mono text-[11px] font-medium text-sky-200">
                {stagingPlan.target_location.site_id}:
                {stagingPlan.target_location.tier}
              </span>
              <span className="font-mono text-[11px] text-slate-500">
                mode: {stagingPlan.target_location.access_mode}
              </span>
            </div>
            <p className="mt-2 break-all font-mono text-[11px] text-slate-700">
              {stagingPlan.target_location.uri}
            </p>
            <p className="mt-0.5 font-mono text-[11px] text-slate-500">
              Root relative: {stagingPlan.target_location.root_relative_path}
            </p>
          </div>

          {stagingPlan.small_files.length > 0 ? (
            <div className="overflow-hidden rounded-lg border border-slate-200/90">
              <ul className="divide-y divide-slate-200/80 bg-white">
                {stagingPlan.small_files.map((item) => (
                  <li
                    key={item.relative_path}
                    className="flex flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 text-xs"
                  >
                    <div className="min-w-0 flex-1">
                      <p className="truncate font-mono font-medium text-obsidian-950">
                        {item.relative_path}
                      </p>
                      <div className="mt-1 flex flex-wrap items-center gap-2 text-[11px] text-slate-500">
                        <span
                          className={`rounded border px-1.5 py-0.5 font-mono text-[10px] font-medium ${
                            STAGE_KIND_STYLES[item.kind] ??
                            STAGE_KIND_STYLES.source
                          }`}
                        >
                          {item.kind}
                        </span>
                        <span className="font-mono">mode {item.mode}</span>
                        <span
                          className="cfo-tabular font-mono"
                          title={`SHA-256: ${item.sha256}`}
                        >
                          sha256:{item.sha256.slice(0, 12)}
                        </span>
                      </div>
                    </div>
                    <span className="cfo-tabular shrink-0 rounded bg-slate-100 px-2 py-0.5 font-mono text-[11px] font-semibold text-slate-700">
                      {formatByteSize(item.byte_size)}
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          ) : (
            <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/60 px-4 py-3 text-xs text-slate-500">
              No staged files attached to this job plan.
            </div>
          )}

          <div className="space-y-2">
            <h5 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Compatibility Notes
            </h5>
            {plan.compatibility_notes.length > 0 ? (
              <ul
                className={`space-y-1.5 rounded-lg border p-3.5 text-xs ${
                  plan.compatibility_ok
                    ? "border-emerald-200 bg-emerald-50/70 text-emerald-950"
                    : "border-amber-200 bg-amber-50/80 text-amber-950"
                }`}
              >
                {plan.compatibility_notes.map((note, idx) => (
                  <li key={`${idx}-${note}`} className="flex gap-2">
                    <span
                      className={`mt-1.5 h-1.5 w-1.5 shrink-0 rounded-full ${
                        plan.compatibility_ok ? "bg-emerald-600" : "bg-amber-600"
                      }`}
                      aria-hidden="true"
                    />
                    <span>{note}</span>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="rounded-lg border border-slate-200/80 bg-slate-50/60 px-3.5 py-2.5 text-xs text-slate-600">
                No compatibility warnings recorded.
              </p>
            )}
          </div>
        </div>
      </div>
    </section>
  );
}

function ApproveSubmitModal({
  operation,
  plan,
  submitting,
  error,
  onCancel,
  onConfirm,
}: {
  operation: OperationRecord;
  plan: JobPlan;
  submitting: boolean;
  error: string | null;
  onCancel: () => void;
  onConfirm: () => void;
}) {
  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !submitting) {
        onCancel();
      }
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [onCancel, submitting]);

  const { resources } = plan.spec;
  const totalGpus = resources.nodes * resources.gpus_per_node;

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-obsidian-950/60 p-4 backdrop-blur-sm"
      onClick={(event) => {
        if (event.target === event.currentTarget && !submitting) {
          onCancel();
        }
      }}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby="approve-submit-modal-title"
        className="w-full max-w-xl rounded-xl border border-slate-200 bg-white shadow-2xl"
      >
        <div className="border-b border-slate-200 px-6 py-4">
          <p className="text-[11px] font-semibold uppercase tracking-[0.1em] text-iri-700">
            Human-in-the-Loop IRI v2 Submission Guard
          </p>
          <h3
            id="approve-submit-modal-title"
            className="mt-1 text-lg font-semibold tracking-tight text-obsidian-950"
          >
            Confirm Job Approval &amp; Submission
          </h3>
          <p className="mt-1 text-xs text-slate-600">
            Confirming will stage{" "}
            <span className="cfo-tabular font-mono font-semibold text-obsidian-900">
              {plan.staging_plan.small_files.length}
            </span>{" "}
            file(s) via IRI v2 filesystem and submit this job with{" "}
            <code className="rounded bg-slate-100 px-1 py-0.5 font-mono text-[11px] text-obsidian-900">
              confirm: true
            </code>
            .
          </p>
        </div>

        <div className="space-y-4 px-6 py-5">
          <dl className="space-y-2.5 rounded-lg border border-slate-200 bg-slate-50/90 p-4 text-xs">
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[135px_minmax(0,1fr)]">
              <dt className="font-medium text-slate-500">Plan ID</dt>
              <dd className="break-all font-mono font-semibold text-obsidian-950">
                {plan.plan_id}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[135px_minmax(0,1fr)]">
              <dt className="font-medium text-slate-500">Operation ID</dt>
              <dd className="break-all font-mono text-obsidian-900">
                {operation.operation_id}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[135px_minmax(0,1fr)]">
              <dt className="font-medium text-slate-500">Target Site</dt>
              <dd className="font-mono font-semibold text-obsidian-950">
                {plan.site_id}
                {plan.spec.resource_id ? (
                  <span className="font-normal text-slate-500">
                    {" "}
                    / {plan.spec.resource_id}
                  </span>
                ) : null}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[135px_minmax(0,1fr)]">
              <dt className="font-medium text-slate-500">Resources</dt>
              <dd className="cfo-tabular font-mono text-obsidian-950">
                {resources.nodes} {resources.nodes === 1 ? "node" : "nodes"} ·{" "}
                {resources.gpus_per_node} GPUs/node ({totalGpus} GPUs total) ·{" "}
                {resources.walltime_minutes} min · {resources.queue_or_qos} /{" "}
                {resources.account}
              </dd>
            </div>
            <div className="grid grid-cols-1 gap-1 sm:grid-cols-[135px_minmax(0,1fr)]">
              <dt className="font-medium text-slate-500">Idempotency Key</dt>
              <dd className="break-all font-mono text-[11px] text-obsidian-900">
                {plan.idempotency_key}
              </dd>
            </div>
          </dl>

          {!plan.compatibility_ok ? (
            <div
              role="alert"
              className="rounded-lg border border-amber-200 bg-amber-50 px-3.5 py-2.5 text-xs text-amber-950"
            >
              <p className="font-semibold text-amber-900">
                Compatibility advisory flagged on this plan
              </p>
              {plan.compatibility_notes.length > 0 ? (
                <p className="mt-1">{plan.compatibility_notes.join(" · ")}</p>
              ) : null}
            </div>
          ) : null}

          {error ? (
            <div
              role="alert"
              className="rounded-lg border border-rose-200 bg-rose-50 px-3.5 py-2.5 text-xs text-rose-900"
            >
              <p className="font-semibold">Submission rejected</p>
              <p className="mt-0.5 font-mono text-[11px]">{error}</p>
            </div>
          ) : null}
        </div>

        <div className="flex flex-wrap items-center justify-end gap-2.5 border-t border-slate-200 bg-slate-50/70 px-6 py-4 rounded-b-xl">
          <button
            type="button"
            onClick={onCancel}
            disabled={submitting}
            className="rounded-lg border border-slate-300 bg-white px-4 py-2 text-xs font-semibold text-slate-700 transition-colors hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            Cancel
          </button>
          <button
            type="button"
            onClick={onConfirm}
            disabled={submitting}
            className="inline-flex items-center gap-2 rounded-lg bg-obsidian-900 px-4 py-2 text-xs font-semibold text-white shadow-sm transition-colors hover:bg-obsidian-800 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {submitting ? "Submitting to IRI v2…" : "Confirm & Submit"}
          </button>
        </div>
      </div>
    </div>
  );
}

function DatasetCard({ dataset }: { dataset: DatasetRecord }) {
  const isCosmonBridge = dataset.legacy_ensemble_id !== null;
  const visibilityClass =
    VISIBILITY_STYLES[dataset.visibility] ?? VISIBILITY_STYLES.private;

  const metadataTags = Object.entries(dataset.domain_metadata ?? {})
    .map(([key, value]) => {
      const formatted = formatMetadataValue(value);
      return formatted ? { key, formatted } : null;
    })
    .filter((entry): entry is { key: string; formatted: string } => entry !== null);

  return (
    <article className="flex flex-col gap-3.5 rounded-xl border border-slate-200/90 bg-slate-50/60 p-4 transition-colors hover:border-slate-300 hover:bg-white">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-1.5">
            {isCosmonBridge ? (
              <span className="cfo-tabular inline-flex items-center rounded bg-obsidian-900 px-2 py-0.5 font-mono text-[11px] font-semibold text-sky-200">
                Ensemble #{dataset.legacy_ensemble_id}
              </span>
            ) : null}
            <span className="inline-flex items-center rounded border border-slate-200 bg-white px-2 py-0.5 font-mono text-[11px] font-medium text-obsidian-900">
              {dataset.pack_schema}
            </span>
            <span
              className={`inline-flex items-center rounded-full border px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wide ${visibilityClass}`}
            >
              {dataset.visibility}
            </span>
          </div>

          <h4 className="mt-2 truncate font-mono text-xs font-semibold text-obsidian-950">
            {dataset.dataset_id}
          </h4>
          <p className="mt-0.5 text-[11px] text-slate-500">
            <span>{dataset.domain_scheme}</span>
            <span className="mx-1.5 text-slate-300">·</span>
            <span>workspace {dataset.workspace}</span>
            <span className="mx-1.5 text-slate-300">·</span>
            <span
              className="font-mono"
              title={`Fingerprint: ${dataset.compatibility_fingerprint}`}
            >
              fp:{truncateToken(dataset.compatibility_fingerprint, 10)}
            </span>
          </p>
        </div>

        {isCosmonBridge ? (
          <span className="shrink-0 rounded-md border border-slate-200 bg-white px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wider text-slate-600">
            Read-Only Bridge
          </span>
        ) : null}
      </div>

      {metadataTags.length > 0 ? (
        <div className="flex flex-wrap gap-1.5" aria-label="Physics metadata">
          {metadataTags.map((tag) => (
            <span
              key={tag.key}
              className="cfo-tabular inline-flex items-center gap-1 rounded-md border border-slate-200/90 bg-white px-2 py-0.5 text-[11px] text-slate-700"
            >
              <span className="text-slate-400">{tag.key}</span>
              <span className="font-mono font-medium text-obsidian-900">
                {tag.formatted}
              </span>
            </span>
          ))}
        </div>
      ) : null}

      <div className="mt-auto space-y-1.5 border-t border-slate-200/80 pt-3">
        <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-slate-500">
          Storage Locations ({dataset.locations.length})
        </p>
        {dataset.locations.length > 0 ? (
          <div className="flex flex-wrap gap-1.5">
            {dataset.locations.map((loc) => (
              <span
                key={`${loc.site_id}:${loc.tier}:${loc.root_relative_path}`}
                title={`${loc.uri} (${loc.access_mode})`}
                className={`inline-flex items-center gap-1.5 rounded-md border px-2 py-1 font-mono text-[11px] ${
                  loc.is_primary
                    ? "border-iri-200 bg-iri-50 text-iri-700"
                    : "border-slate-200 bg-white text-slate-700"
                }`}
              >
                <span className="font-semibold">
                  {loc.site_id}:{loc.tier}
                </span>
                <span className="rounded bg-white/80 px-1 text-[10px] text-slate-500">
                  {loc.access_mode}
                </span>
              </span>
            ))}
          </div>
        ) : (
          <p className="text-xs text-slate-500">No storage locations attached.</p>
        )}
      </div>
    </article>
  );
}

export function Jobs() {
  const [operations, setOperations] = useState<OperationRecord[]>([]);
  const [datasets, setDatasets] = useState<DatasetRecord[]>([]);
  const [loading, setLoading] = useState<boolean>(true);
  const [refreshing, setRefreshing] = useState<boolean>(false);
  const [operationsError, setOperationsError] = useState<string | null>(null);
  const [datasetsError, setDatasetsError] = useState<string | null>(null);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);

  const [siteFilter, setSiteFilter] = useState<string>("all");
  const [stateFilter, setStateFilter] = useState<string>("all");

  const [planFormOpen, setPlanFormOpen] = useState<boolean>(false);
  const [planForm, setPlanForm] =
    useState<DryRunFormState>(INITIAL_DRY_RUN_FORM);
  const [planning, setPlanning] = useState<boolean>(false);
  const [planError, setPlanError] = useState<string | null>(null);

  const [inspectedOperationId, setInspectedOperationId] = useState<
    string | null
  >(null);
  const [confirmingOperationId, setConfirmingOperationId] = useState<
    string | null
  >(null);
  const [submittingPlan, setSubmittingPlan] = useState<boolean>(false);
  const [submitError, setSubmitError] = useState<string | null>(null);

  const [syncingOperationIds, setSyncingOperationIds] = useState<
    Record<string, boolean>
  >({});
  const [actionNotice, setActionNotice] = useState<{
    tone: "success" | "error";
    text: string;
  } | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const hasLoadedRef = useRef<boolean>(false);

  const loadWorkspaceData = useCallback(async (isManualRefresh: boolean) => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    if (isManualRefresh || hasLoadedRef.current) {
      setRefreshing(true);
    } else {
      setLoading(true);
    }
    setOperationsError(null);
    setDatasetsError(null);

    const [opsResult, datasetsResult] = await Promise.allSettled([
      fetchOperations(undefined, controller.signal),
      fetchDatasets({ include_cosmon: true }, controller.signal),
    ]);

    if (controller.signal.aborted) {
      return;
    }

    let anySuccess = false;

    if (opsResult.status === "fulfilled") {
      setOperations(
        Array.isArray(opsResult.value.operations)
          ? opsResult.value.operations
          : [],
      );
      anySuccess = true;
    } else if (!isAbortError(opsResult.reason)) {
      setOperationsError(
        extractErrorMessage(
          opsResult.reason,
          "Unable to load cross-facility operations.",
        ),
      );
    }

    if (datasetsResult.status === "fulfilled") {
      setDatasets(
        Array.isArray(datasetsResult.value.datasets)
          ? datasetsResult.value.datasets
          : [],
      );
      anySuccess = true;
    } else if (!isAbortError(datasetsResult.reason)) {
      setDatasetsError(
        extractErrorMessage(
          datasetsResult.reason,
          "Unable to load CoSMoN bridge datasets.",
        ),
      );
    }

    if (anySuccess) {
      setLastSyncedAt(new Date().toISOString());
      hasLoadedRef.current = true;
    }

    if (abortRef.current === controller) {
      setLoading(false);
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    void loadWorkspaceData(false);
    return () => {
      abortRef.current?.abort();
    };
  }, [loadWorkspaceData]);

  const discoveredSites = useMemo(() => {
    const ordered: string[] = [...KNOWN_SITES];
    const seen = new Set<string>(ordered);
    for (const op of operations) {
      if (op.site_id && !seen.has(op.site_id)) {
        seen.add(op.site_id);
        ordered.push(op.site_id);
      }
    }
    for (const ds of datasets) {
      for (const loc of ds.locations ?? []) {
        if (loc.site_id && !seen.has(loc.site_id)) {
          seen.add(loc.site_id);
          ordered.push(loc.site_id);
        }
      }
    }
    return ordered;
  }, [datasets, operations]);

  const plannedOperations = useMemo(
    () => operations.filter((op) => op.state === "PLANNED"),
    [operations],
  );

  const filteredOperations = useMemo(
    () =>
      operations.filter((op) => {
        if (siteFilter !== "all" && op.site_id !== siteFilter) {
          return false;
        }
        if (stateFilter !== "all" && op.state !== stateFilter) {
          return false;
        }
        return true;
      }),
    [operations, siteFilter, stateFilter],
  );

  const inspectedOperation = useMemo(
    () =>
      inspectedOperationId
        ? (operations.find(
            (op) => op.operation_id === inspectedOperationId,
          ) ?? null)
        : null,
    [inspectedOperationId, operations],
  );

  const confirmingOperation = useMemo(
    () =>
      confirmingOperationId
        ? (operations.find(
            (op) => op.operation_id === confirmingOperationId,
          ) ?? null)
        : null,
    [confirmingOperationId, operations],
  );

  const summaryStats = useMemo(() => {
    const activeSites = new Set(operations.map((op) => op.site_id)).size;
    const inFlight = operations.filter((op) =>
      ACTIVE_FLIGHT_STATES.has(op.state),
    ).length;
    const cosmonBridgeCount = datasets.filter(
      (ds) => ds.legacy_ensemble_id !== null,
    ).length;
    return {
      totalOperations: operations.length,
      activeSites,
      plannedCount: plannedOperations.length,
      inFlight,
      totalDatasets: datasets.length,
      cosmonBridgeCount,
    };
  }, [datasets, operations, plannedOperations.length]);

  const handleSitePresetChange = (nextSiteId: string) => {
    setPlanForm((prev) => {
      const prevPreset = SITE_PLAN_PRESETS[prev.site_id];
      const nextPreset = SITE_PLAN_PRESETS[nextSiteId];
      if (!nextPreset) {
        return { ...prev, site_id: nextSiteId };
      }
      return {
        ...prev,
        site_id: nextSiteId,
        gpus_per_node:
          !prevPreset || prev.gpus_per_node === prevPreset.gpus_per_node
            ? nextPreset.gpus_per_node
            : prev.gpus_per_node,
        queue_or_qos:
          !prevPreset || prev.queue_or_qos === prevPreset.queue_or_qos
            ? nextPreset.queue_or_qos
            : prev.queue_or_qos,
        account:
          !prevPreset || prev.account === prevPreset.account
            ? nextPreset.account
            : prev.account,
      };
    });
  };

  const handleCreatePlan = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setPlanning(true);
    setPlanError(null);
    setActionNotice(null);

    try {
      const response = await planJob({
        pack_name: planForm.pack_name.trim() || "usqcd-benchmark",
        site_id: planForm.site_id,
        params: {
          code_name: planForm.code_name,
          lattice_volume: planForm.lattice_volume.trim(),
          ogeom: planForm.ogeom.trim(),
          nodes: Number(planForm.nodes),
          gpus_per_node: Number(planForm.gpus_per_node),
          walltime_minutes: Number(planForm.walltime_minutes),
          queue_or_qos: planForm.queue_or_qos.trim(),
          account: planForm.account.trim(),
          precision: planForm.precision,
          rhs_batch: Number(planForm.rhs_batch),
        },
        dataset_id: planForm.dataset_id ? planForm.dataset_id : null,
        build_id: null,
      });

      const normalizedOp: OperationRecord = response.operation.plan
        ? response.operation
        : { ...response.operation, plan: response.plan };

      setOperations((prev) => upsertOperationInList(prev, normalizedOp));
      setInspectedOperationId(normalizedOp.operation_id);
      setPlanFormOpen(false);
      setActionNotice({
        tone: "success",
        text: `Dry-run plan ${response.plan.plan_id} persisted for ${response.plan.site_id}. Review and approve below when ready.`,
      });
    } catch (err: unknown) {
      setPlanError(
        extractErrorMessage(err, "Unable to generate dry-run job plan."),
      );
    } finally {
      setPlanning(false);
    }
  };

  const handleOpenApproveModal = (operation: OperationRecord) => {
    setSubmitError(null);
    setConfirmingOperationId(operation.operation_id);
  };

  const handleConfirmSubmit = async () => {
    if (!confirmingOperation || !confirmingOperation.plan) {
      return;
    }
    setSubmittingPlan(true);
    setSubmitError(null);
    setActionNotice(null);

    const targetPlanId = confirmingOperation.plan.plan_id;
    try {
      const response = await submitJob({
        plan_id: targetPlanId,
        confirm: true,
      });
      setOperations((prev) => upsertOperationInList(prev, response.operation));
      setConfirmingOperationId(null);
      if (inspectedOperationId === response.operation.operation_id) {
        setInspectedOperationId(null);
      }
      setActionNotice({
        tone: "success",
        text: `Submitted ${targetPlanId} to ${response.operation.site_id} (${
          response.operation.facility_job_id ?? response.operation.state
        }).`,
      });
    } catch (err: unknown) {
      setSubmitError(
        extractErrorMessage(err, "Failed to submit job plan via IRI v2."),
      );
    } finally {
      setSubmittingPlan(false);
    }
  };

  const handleSyncRow = async (operation: OperationRecord) => {
    const opId = operation.operation_id;
    setSyncingOperationIds((prev) => ({ ...prev, [opId]: true }));
    setActionNotice(null);

    try {
      const response = await syncOperation(opId);
      setOperations((prev) => upsertOperationInList(prev, response.operation));
      setActionNotice({
        tone: "success",
        text: `Synced ${opId}: state is now ${response.operation.state}.`,
      });
    } catch (err: unknown) {
      setActionNotice({
        tone: "error",
        text: `Sync failed for ${opId} (${extractErrorMessage(
          err,
          "Facility status poll failed",
        )}).`,
      });
    } finally {
      setSyncingOperationIds((prev) => {
        const next = { ...prev };
        delete next[opId];
        return next;
      });
    }
  };

  const orderedDatasets = useMemo(() => {
    return [...datasets].sort((a, b) => {
      const aCosmon = a.legacy_ensemble_id !== null ? 0 : 1;
      const bCosmon = b.legacy_ensemble_id !== null ? 0 : 1;
      if (aCosmon !== bCosmon) return aCosmon - bCosmon;
      if (a.legacy_ensemble_id !== null && b.legacy_ensemble_id !== null) {
        return a.legacy_ensemble_id - b.legacy_ensemble_id;
      }
      return a.dataset_id.localeCompare(b.dataset_id);
    });
  }, [datasets]);

  const filtersActive = siteFilter !== "all" || stateFilter !== "all";

  return (
    <div className="space-y-6" aria-busy={loading || refreshing}>
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-[11px] font-semibold uppercase tracking-[0.12em] text-iri-700">
            Job Orchestration · View 2
          </p>
          <h2 className="mt-1 text-2xl font-semibold tracking-tight text-obsidian-950">
            Jobs &amp; IRI Orchestration
          </h2>
          <p className="mt-1 max-w-2xl text-sm text-slate-600">
            Plan dry-run USQCD workloads, inspect staged artifacts, approve
            human-in-the-loop submissions via DOE IRI v2, and browse read-only
            CoSMoN ensembles.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          {lastSyncedAt ? (
            <span className="cfo-tabular font-mono text-xs text-slate-500">
              Synced {formatUtcTimestamp(lastSyncedAt)}
            </span>
          ) : null}
          <button
            type="button"
            aria-expanded={planFormOpen}
            onClick={() => {
              setPlanError(null);
              setPlanFormOpen((prev) => !prev);
            }}
            className={`inline-flex items-center gap-2 rounded-lg px-3.5 py-2 text-xs font-semibold shadow-sm transition-colors ${
              planFormOpen
                ? "border border-iri-200 bg-iri-50 text-iri-700 hover:bg-iri-100"
                : "bg-obsidian-900 text-white hover:bg-obsidian-800"
            }`}
          >
            <span>{planFormOpen ? "Hide Dry-Run Planner" : "New Dry-Run Plan"}</span>
          </button>
          <button
            type="button"
            onClick={() => void loadWorkspaceData(true)}
            disabled={loading || refreshing}
            className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 shadow-sm transition-colors hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            <RefreshIcon spinning={refreshing} />
            <span>{refreshing ? "Refreshing…" : "Refresh"}</span>
          </button>
        </div>
      </div>

      {actionNotice ? (
        <div
          role={actionNotice.tone === "error" ? "alert" : "status"}
          className={`flex flex-wrap items-center justify-between gap-3 rounded-xl border px-4 py-3 text-xs ${
            actionNotice.tone === "error"
              ? "border-rose-200 bg-rose-50 text-rose-900"
              : "border-emerald-200 bg-emerald-50 text-emerald-900"
          }`}
        >
          <span>{actionNotice.text}</span>
          <button
            type="button"
            onClick={() => setActionNotice(null)}
            className={`rounded border bg-white/80 px-2 py-0.5 text-[11px] font-semibold hover:bg-white ${
              actionNotice.tone === "error"
                ? "border-rose-300 text-rose-900"
                : "border-emerald-300 text-emerald-900"
            }`}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {planFormOpen ? (
        <section
          aria-label="New Dry-Run Plan"
          className="rounded-xl border border-iri-200 bg-white p-5 shadow-panel"
        >
          <div className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-100 pb-4">
            <div>
              <h3 className="text-sm font-semibold text-obsidian-950">
                Dry-Run USQCD Benchmark Planner
              </h3>
              <p className="mt-0.5 text-xs text-slate-600">
                Renders a scheduler-agnostic{" "}
                <code className="rounded bg-slate-100 px-1 py-0.5 font-mono text-[11px] text-obsidian-900">
                  CanonicalJobSpec
                </code>{" "}
                and persists a <code className="font-mono">PLANNED</code>{" "}
                operation without submitting to a facility.
              </p>
            </div>
            <span className="rounded-md border border-iri-200 bg-iri-50 px-2 py-0.5 font-mono text-[11px] font-semibold text-iri-700">
              POST /api/v1/jobs/plan
            </span>
          </div>

          <form onSubmit={(e) => void handleCreatePlan(e)} className="mt-4 space-y-4">
            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 lg:grid-cols-4">
              <div>
                <label
                  htmlFor="plan-site-id"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Target Site
                </label>
                <select
                  id="plan-site-id"
                  value={planForm.site_id}
                  onChange={(e) => handleSitePresetChange(e.target.value)}
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                >
                  {discoveredSites.map((siteId) => (
                    <option key={siteId} value={siteId}>
                      {siteId}
                    </option>
                  ))}
                </select>
              </div>

              <div>
                <label
                  htmlFor="plan-pack-name"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Workflow Pack
                </label>
                <input
                  id="plan-pack-name"
                  type="text"
                  required
                  value={planForm.pack_name}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      pack_name: e.target.value,
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-code-name"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  USQCD Code
                </label>
                <select
                  id="plan-code-name"
                  value={planForm.code_name}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      code_name: e.target.value as "grid" | "quda" | "wit",
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                >
                  <option value="grid">grid</option>
                  <option value="quda">quda</option>
                  <option value="wit">wit</option>
                </select>
              </div>

              <div>
                <label
                  htmlFor="plan-precision"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Precision
                </label>
                <select
                  id="plan-precision"
                  value={planForm.precision}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      precision: e.target.value as "mixed" | "double",
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                >
                  <option value="mixed">mixed</option>
                  <option value="double">double</option>
                </select>
              </div>

              <div>
                <label
                  htmlFor="plan-lattice-volume"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Lattice Volume
                </label>
                <input
                  id="plan-lattice-volume"
                  type="text"
                  required
                  value={planForm.lattice_volume}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      lattice_volume: e.target.value,
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-ogeom"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  MPI Geometry (ogeom)
                </label>
                <input
                  id="plan-ogeom"
                  type="text"
                  required
                  value={planForm.ogeom}
                  onChange={(e) =>
                    setPlanForm((prev) => ({ ...prev, ogeom: e.target.value }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-nodes"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Nodes
                </label>
                <input
                  id="plan-nodes"
                  type="number"
                  min={1}
                  required
                  value={planForm.nodes}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      nodes: Math.max(1, Number(e.target.value) || 1),
                    }))
                  }
                  className="cfo-tabular mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-gpus"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  GPUs / Node
                </label>
                <input
                  id="plan-gpus"
                  type="number"
                  min={0}
                  required
                  value={planForm.gpus_per_node}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      gpus_per_node: Math.max(0, Number(e.target.value) || 0),
                    }))
                  }
                  className="cfo-tabular mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-walltime"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Walltime (min)
                </label>
                <input
                  id="plan-walltime"
                  type="number"
                  min={1}
                  required
                  value={planForm.walltime_minutes}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      walltime_minutes: Math.max(1, Number(e.target.value) || 1),
                    }))
                  }
                  className="cfo-tabular mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-queue"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Queue / QoS
                </label>
                <input
                  id="plan-queue"
                  type="text"
                  required
                  value={planForm.queue_or_qos}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      queue_or_qos: e.target.value,
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-account"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  Account
                </label>
                <input
                  id="plan-account"
                  type="text"
                  required
                  value={planForm.account}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      account: e.target.value,
                    }))
                  }
                  className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              <div>
                <label
                  htmlFor="plan-rhs-batch"
                  className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                >
                  RHS Batch
                </label>
                <input
                  id="plan-rhs-batch"
                  type="number"
                  min={1}
                  required
                  value={planForm.rhs_batch}
                  onChange={(e) =>
                    setPlanForm((prev) => ({
                      ...prev,
                      rhs_batch: Math.max(1, Number(e.target.value) || 1),
                    }))
                  }
                  className="cfo-tabular mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                />
              </div>

              {datasets.length > 0 ? (
                <div className="sm:col-span-2">
                  <label
                    htmlFor="plan-dataset-id"
                    className="block text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-600"
                  >
                    Dataset (Optional)
                  </label>
                  <select
                    id="plan-dataset-id"
                    value={planForm.dataset_id}
                    onChange={(e) =>
                      setPlanForm((prev) => ({
                        ...prev,
                        dataset_id: e.target.value,
                      }))
                    }
                    className="mt-1 block w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                  >
                    <option value="">None (standalone benchmark)</option>
                    {orderedDatasets.map((ds) => (
                      <option key={ds.dataset_id} value={ds.dataset_id}>
                        {ds.dataset_id}
                        {ds.legacy_ensemble_id !== null
                          ? ` (CoSMoN #${ds.legacy_ensemble_id})`
                          : ""}
                      </option>
                    ))}
                  </select>
                </div>
              ) : null}
            </div>

            {planError ? (
              <div
                role="alert"
                className="rounded-lg border border-rose-200 bg-rose-50 px-3.5 py-2.5 text-xs text-rose-900"
              >
                <p className="font-semibold">Dry-run planning failed</p>
                <p className="mt-0.5 font-mono text-[11px]">{planError}</p>
              </div>
            ) : null}

            <div className="flex flex-wrap items-center justify-end gap-2.5 border-t border-slate-100 pt-3">
              <button
                type="button"
                onClick={() => setPlanFormOpen(false)}
                disabled={planning}
                className="rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-slate-700 hover:bg-slate-50 disabled:opacity-60"
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={planning}
                className="inline-flex items-center rounded-lg bg-iri-600 px-4 py-2 text-xs font-semibold text-white shadow-sm transition-colors hover:bg-iri-700 disabled:cursor-not-allowed disabled:opacity-60"
              >
                {planning ? "Planning…" : "Generate Dry-Run Plan"}
              </button>
            </div>
          </form>
        </section>
      ) : null}

      {operationsError && operations.length > 0 ? (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-amber-200 bg-amber-50 px-4 py-3 text-xs text-amber-900"
        >
          <span>
            Operations refresh failed ({operationsError}). Showing last observed
            catalog snapshot.
          </span>
          <button
            type="button"
            onClick={() => void loadWorkspaceData(true)}
            className="rounded-md border border-amber-300 bg-white px-2.5 py-1 font-semibold text-amber-900 hover:bg-amber-100"
          >
            Retry
          </button>
        </div>
      ) : null}

      {loading ? (
        <JobsSkeleton />
      ) : (
        <>
          <section
            aria-label="Job orchestration summary"
            className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4"
          >
            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Catalog Operations
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {summaryStats.totalOperations}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Across {summaryStats.activeSites}{" "}
                {summaryStats.activeSites === 1 ? "facility" : "facilities"}
              </p>
            </div>

            <div
              className={`rounded-xl border p-4 shadow-panel ${
                summaryStats.plannedCount > 0
                  ? "border-iri-200 bg-iri-50/40"
                  : "border-slate-200/90 bg-white"
              }`}
            >
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Pending Approval
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {summaryStats.plannedCount}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                {summaryStats.plannedCount > 0
                  ? "Persisted PLANNED jobs awaiting review"
                  : "Approval queue clear"}
              </p>
            </div>

            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Active in Flight
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {summaryStats.inFlight}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Pending, queued, or running via IRI v2
              </p>
            </div>

            <div className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Catalog Datasets
              </p>
              <p className="cfo-tabular mt-2 font-mono text-2xl font-semibold text-obsidian-950">
                {summaryStats.totalDatasets}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                {summaryStats.cosmonBridgeCount} CoSMoN read-only bridge
              </p>
            </div>
          </section>

          {operationsError && operations.length === 0 ? (
            <section
              role="alert"
              className="rounded-xl border border-rose-200 bg-white p-6 shadow-panel"
            >
              <p className="text-xs font-semibold uppercase tracking-[0.08em] text-rose-700">
                Operations API Unavailable
              </p>
              <h3 className="mt-1 text-base font-semibold text-obsidian-950">
                Unable to retrieve cross-facility operations
              </h3>
              <p className="mt-1.5 font-mono text-xs text-slate-600">
                {operationsError}
              </p>
              <div className="mt-4">
                <button
                  type="button"
                  onClick={() => void loadWorkspaceData(true)}
                  className="inline-flex items-center gap-2 rounded-lg bg-obsidian-900 px-4 py-2 text-xs font-semibold text-white transition-colors hover:bg-obsidian-800"
                >
                  Retry connection
                </button>
              </div>
            </section>
          ) : (
            <>
              <section
                aria-label="Pending Approval"
                className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
              >
                <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-200/80 px-5 py-4">
                  <div>
                    <div className="flex items-center gap-2.5">
                      <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
                        Pending Approval
                      </h3>
                      <span className="cfo-tabular inline-flex items-center rounded-full border border-iri-200 bg-iri-50 px-2.5 py-0.5 font-mono text-xs font-semibold text-iri-700">
                        {plannedOperations.length} PLANNED
                      </span>
                    </div>
                    <p className="mt-0.5 text-xs text-slate-500">
                      Cross-process dry-run and MCP-planned jobs persisted in{" "}
                      <code className="font-mono text-slate-700">
                        cfo_operations
                      </code>
                      . Inspect specs and staged files before approving submission.
                    </p>
                  </div>
                </div>

                <div className="p-5">
                  {plannedOperations.length > 0 ? (
                    <div className="grid grid-cols-1 gap-3.5 lg:grid-cols-2">
                      {plannedOperations.map((op) => {
                        const plan = op.plan;
                        const isInspected =
                          inspectedOperation?.operation_id === op.operation_id;
                        return (
                          <article
                            key={op.operation_id}
                            aria-label={`Planned operation ${op.operation_id}`}
                            className={`flex flex-col justify-between gap-3.5 rounded-xl border p-4 transition-all ${
                              isInspected
                                ? "border-iri-600 bg-iri-50/40 shadow-sm"
                                : "border-slate-200/90 bg-slate-50/60 hover:border-slate-300 hover:bg-white"
                            }`}
                          >
                            <div className="space-y-2">
                              <div className="flex flex-wrap items-center justify-between gap-2">
                                <div className="flex flex-wrap items-center gap-2">
                                  <span className="inline-flex items-center rounded bg-obsidian-900 px-2 py-0.5 font-mono text-[11px] font-medium text-sky-200">
                                    {op.site_id}
                                  </span>
                                  <span className="font-mono text-xs font-semibold text-obsidian-950">
                                    {op.pack_name}
                                  </span>
                                </div>
                                {plan ? (
                                  <span
                                    className={`rounded-full border px-2 py-0.5 text-[10px] font-semibold ${
                                      plan.compatibility_ok
                                        ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                                        : "border-amber-200 bg-amber-50 text-amber-800"
                                    }`}
                                  >
                                    {plan.compatibility_ok
                                      ? "Compatible"
                                      : "Check notes"}
                                  </span>
                                ) : null}
                              </div>

                              <div className="space-y-0.5 font-mono text-xs">
                                <p className="text-obsidian-900">
                                  <span className="font-sans text-slate-500">
                                    Plan:{" "}
                                  </span>
                                  {plan ? plan.plan_id : "Plan payload missing"}
                                </p>
                                <p className="text-[11px] text-slate-500">
                                  Op: {op.operation_id} · Key:{" "}
                                  <span title={op.idempotency_key}>
                                    {truncateToken(op.idempotency_key, 12)}
                                  </span>
                                </p>
                              </div>

                              {plan ? (
                                <div className="cfo-tabular flex flex-wrap gap-x-3 gap-y-1 text-xs text-slate-600">
                                  <span>
                                    <strong className="font-mono text-obsidian-900">
                                      {plan.spec.resources.nodes}
                                    </strong>{" "}
                                    {plan.spec.resources.nodes === 1
                                      ? "node"
                                      : "nodes"}
                                  </span>
                                  <span>
                                    <strong className="font-mono text-obsidian-900">
                                      {plan.spec.resources.gpus_per_node}
                                    </strong>{" "}
                                    GPUs/node
                                  </span>
                                  <span>
                                    <strong className="font-mono text-obsidian-900">
                                      {plan.spec.resources.walltime_minutes}
                                    </strong>{" "}
                                    min
                                  </span>
                                  <span>
                                    <strong className="font-mono text-obsidian-900">
                                      {plan.staging_plan.small_files.length}
                                    </strong>{" "}
                                    staged{" "}
                                    {plan.staging_plan.small_files.length === 1
                                      ? "file"
                                      : "files"}
                                  </span>
                                </div>
                              ) : null}
                            </div>

                            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-slate-200/80 pt-3">
                              <span className="cfo-tabular font-mono text-[11px] text-slate-500">
                                {formatUtcTimestamp(
                                  plan?.created_at ?? op.updated_at,
                                )}
                              </span>
                              <div className="flex items-center gap-2">
                                {plan ? (
                                  <button
                                    type="button"
                                    onClick={() =>
                                      setInspectedOperationId((prev) =>
                                        prev === op.operation_id
                                          ? null
                                          : op.operation_id,
                                      )
                                    }
                                    className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-obsidian-900 transition-colors hover:border-slate-400 hover:bg-slate-50"
                                  >
                                    {isInspected ? "Hide Plan" : "Inspect Plan"}
                                  </button>
                                ) : null}
                                <button
                                  type="button"
                                  disabled={!plan || submittingPlan}
                                  onClick={() => handleOpenApproveModal(op)}
                                  className="rounded-lg bg-obsidian-900 px-3 py-1.5 text-xs font-semibold text-white transition-colors hover:bg-obsidian-800 disabled:cursor-not-allowed disabled:opacity-50"
                                >
                                  Approve &amp; Submit
                                </button>
                              </div>
                            </div>
                          </article>
                        );
                      })}
                    </div>
                  ) : (
                    <div className="flex items-center gap-2.5 rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-4 py-3 text-xs text-slate-600">
                      <span
                        className="h-2 w-2 rounded-full bg-emerald-500"
                        aria-hidden="true"
                      />
                      <span>
                        No planned jobs awaiting approval. Open{" "}
                        <strong className="font-semibold text-obsidian-900">
                          New Dry-Run Plan
                        </strong>{" "}
                        or invoke MCP{" "}
                        <code className="font-mono text-obsidian-900">
                          cfo_plan_job
                        </code>{" "}
                        to stage a job for review.
                      </span>
                    </div>
                  )}
                </div>
              </section>

              {inspectedOperation && inspectedOperation.plan ? (
                <PlanInspectorDrawer
                  operation={inspectedOperation}
                  plan={inspectedOperation.plan}
                  onClose={() => setInspectedOperationId(null)}
                  onRequestApprove={handleOpenApproveModal}
                  isSubmitting={submittingPlan}
                />
              ) : null}

              <section
                aria-label="Cross-Facility Operations"
                className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
              >
                <div className="flex flex-wrap items-center justify-between gap-4 border-b border-slate-200/80 px-5 py-4">
                  <div>
                    <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
                      Cross-Facility Operations
                    </h3>
                    <p className="cfo-tabular mt-0.5 text-xs text-slate-500">
                      Showing {filteredOperations.length} of {operations.length}{" "}
                      tracked{" "}
                      {operations.length === 1 ? "operation" : "operations"}
                    </p>
                  </div>

                  <div className="flex flex-wrap items-center gap-3">
                    <div className="flex items-center gap-2">
                      <label
                        htmlFor="jobs-filter-site"
                        className="text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500"
                      >
                        Site
                      </label>
                      <select
                        id="jobs-filter-site"
                        aria-label="Filter by site"
                        value={siteFilter}
                        onChange={(e) => setSiteFilter(e.target.value)}
                        className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                      >
                        <option value="all">All sites</option>
                        {discoveredSites.map((siteId) => (
                          <option key={siteId} value={siteId}>
                            {siteId}
                          </option>
                        ))}
                      </select>
                    </div>

                    <div className="flex items-center gap-2">
                      <label
                        htmlFor="jobs-filter-state"
                        className="text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500"
                      >
                        State
                      </label>
                      <select
                        id="jobs-filter-state"
                        aria-label="Filter by state"
                        value={stateFilter}
                        onChange={(e) => setStateFilter(e.target.value)}
                        className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none"
                      >
                        <option value="all">All states</option>
                        {ALL_JOB_STATES.map((jobState) => (
                          <option key={jobState} value={jobState}>
                            {jobState}
                          </option>
                        ))}
                      </select>
                    </div>

                    {filtersActive ? (
                      <button
                        type="button"
                        onClick={() => {
                          setSiteFilter("all");
                          setStateFilter("all");
                        }}
                        className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs font-semibold text-slate-700 hover:bg-slate-100"
                      >
                        Reset
                      </button>
                    ) : null}
                  </div>
                </div>

                {operations.length === 0 ? (
                  <div className="p-8 text-center">
                    <h4 className="text-sm font-semibold text-obsidian-950">
                      No cross-facility operations recorded yet
                    </h4>
                    <p className="mx-auto mt-1 max-w-md text-xs text-slate-600">
                      Create a dry-run job plan from the toolbar above or run{" "}
                      <code className="rounded bg-slate-100 px-1 py-0.5 font-mono text-obsidian-900">
                        cfo plan
                      </code>{" "}
                      to stage a job on Perlmutter or Frontier.
                    </p>
                  </div>
                ) : filteredOperations.length === 0 ? (
                  <div className="p-8 text-center">
                    <h4 className="text-sm font-semibold text-obsidian-950">
                      No operations match the active filters
                    </h4>
                    <p className="mt-1 text-xs text-slate-600">
                      Adjust the site or state selector to view all{" "}
                      {operations.length} catalog operations.
                    </p>
                    <button
                      type="button"
                      onClick={() => {
                        setSiteFilter("all");
                        setStateFilter("all");
                      }}
                      className="mt-3 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-obsidian-900 hover:bg-slate-50"
                    >
                      Clear filters
                    </button>
                  </div>
                ) : (
                  <div className="overflow-x-auto">
                    <table className="min-w-full divide-y divide-slate-200/90 text-left text-xs">
                      <thead className="bg-slate-50/90 text-[11px] font-semibold uppercase tracking-[0.06em] text-slate-500">
                        <tr>
                          <th scope="col" className="px-5 py-3">
                            Operation ID
                          </th>
                          <th scope="col" className="px-4 py-3">
                            Site
                          </th>
                          <th scope="col" className="px-4 py-3">
                            Pack
                          </th>
                          <th scope="col" className="px-4 py-3">
                            State
                          </th>
                          <th scope="col" className="px-4 py-3">
                            Facility Job ID
                          </th>
                          <th scope="col" className="px-4 py-3">
                            Idempotency Key
                          </th>
                          <th scope="col" className="px-4 py-3">
                            Updated
                          </th>
                          <th scope="col" className="px-5 py-3 text-right">
                            Actions
                          </th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-200/70 bg-white">
                        {filteredOperations.map((op) => {
                          const isPlanned = op.state === "PLANNED";
                          const isRowSyncing = Boolean(
                            syncingOperationIds[op.operation_id],
                          );
                          return (
                            <tr
                              key={op.operation_id}
                              className="transition-colors hover:bg-slate-50/80"
                            >
                              <td className="px-5 py-3.5 align-top">
                                <div className="cfo-tabular font-mono font-semibold text-obsidian-950">
                                  {op.operation_id}
                                </div>
                                {op.dataset_id ? (
                                  <div className="mt-0.5 font-mono text-[11px] text-slate-500">
                                    ds:{op.dataset_id}
                                  </div>
                                ) : null}
                                {op.error ? (
                                  <div className="mt-1 max-w-xs font-mono text-[11px] text-rose-700">
                                    {op.error}
                                  </div>
                                ) : null}
                              </td>

                              <td className="whitespace-nowrap px-4 py-3.5 align-top">
                                <span className="inline-flex items-center rounded border border-slate-200 bg-slate-50 px-2 py-0.5 font-mono text-[11px] font-medium text-obsidian-900">
                                  {op.site_id}
                                </span>
                                {op.resource_id ? (
                                  <div className="mt-0.5 font-mono text-[10px] text-slate-500">
                                    {op.resource_id}
                                  </div>
                                ) : null}
                              </td>

                              <td className="whitespace-nowrap px-4 py-3.5 align-top">
                                <div className="font-mono font-medium text-obsidian-900">
                                  {op.pack_name}
                                </div>
                                <div className="mt-0.5 text-[11px] text-slate-500">
                                  {op.job_kind}
                                </div>
                              </td>

                              <td className="whitespace-nowrap px-4 py-3.5 align-top">
                                <JobStateBadge state={op.state} />
                              </td>

                              <td className="cfo-tabular whitespace-nowrap px-4 py-3.5 align-top font-mono">
                                {op.facility_job_id ? (
                                  <span className="rounded bg-slate-100 px-2 py-0.5 font-semibold text-obsidian-950">
                                    {op.facility_job_id}
                                  </span>
                                ) : (
                                  <span className="text-slate-400">
                                    Unassigned
                                  </span>
                                )}
                              </td>

                              <td className="cfo-tabular whitespace-nowrap px-4 py-3.5 align-top font-mono text-[11px] text-slate-600">
                                <span title={op.idempotency_key}>
                                  {truncateToken(op.idempotency_key, 12)}
                                </span>
                              </td>

                              <td className="cfo-tabular whitespace-nowrap px-4 py-3.5 align-top font-mono text-[11px] text-slate-500">
                                {formatUtcTimestamp(op.updated_at)}
                              </td>

                              <td className="whitespace-nowrap px-5 py-3.5 text-right align-top">
                                <div className="inline-flex items-center justify-end gap-1.5">
                                  {op.plan ? (
                                    <button
                                      type="button"
                                      onClick={() =>
                                        setInspectedOperationId(op.operation_id)
                                      }
                                      className="rounded-md border border-slate-200 bg-white px-2.5 py-1 text-[11px] font-semibold text-slate-700 hover:border-slate-300 hover:bg-slate-50"
                                    >
                                      Inspect
                                    </button>
                                  ) : null}
                                  <button
                                    type="button"
                                    aria-label={`Sync ${op.operation_id}`}
                                    disabled={isPlanned || isRowSyncing}
                                    onClick={() => void handleSyncRow(op)}
                                    className="rounded-md border border-slate-300 bg-white px-2.5 py-1 text-[11px] font-semibold text-obsidian-900 transition-colors hover:border-iri-600 hover:text-iri-700 disabled:cursor-not-allowed disabled:border-slate-200 disabled:bg-slate-50 disabled:text-slate-400"
                                  >
                                    {isRowSyncing ? "Syncing…" : "Sync"}
                                  </button>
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

          <section
            aria-label="CoSMoN Perlmutter Ensembles"
            className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
          >
            <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-200/80 px-5 py-4">
              <div>
                <div className="flex flex-wrap items-center gap-2">
                  <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
                    CoSMoN Perlmutter Ensembles
                  </h3>
                  <span className="rounded-full border border-slate-200 bg-slate-100 px-2.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider text-slate-700">
                    Read-Only Bridge
                  </span>
                </div>
                <p className="mt-0.5 text-xs text-slate-500">
                  Live read-only projection from v1{" "}
                  <code className="font-mono text-slate-700">mdwf_db</code>{" "}
                  ensembles and multi-site CFO datasets. Source CoSMoN
                  collections are never mutated.
                </p>
              </div>
              <span className="cfo-tabular font-mono text-xs text-slate-500">
                {summaryStats.totalDatasets}{" "}
                {summaryStats.totalDatasets === 1 ? "dataset" : "datasets"} ·{" "}
                {summaryStats.cosmonBridgeCount} CoSMoN
              </span>
            </div>

            <div className="p-5">
              {datasetsError ? (
                <div
                  role="alert"
                  className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-900"
                >
                  <span>
                    Failed to load CoSMoN bridge datasets ({datasetsError}).
                  </span>
                  <button
                    type="button"
                    onClick={() => void loadWorkspaceData(true)}
                    className="rounded-md border border-rose-300 bg-white px-2.5 py-1 font-semibold text-rose-900 hover:bg-rose-100"
                  >
                    Retry
                  </button>
                </div>
              ) : orderedDatasets.length > 0 ? (
                <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
                  {orderedDatasets.map((dataset) => (
                    <DatasetCard key={dataset.dataset_id} dataset={dataset} />
                  ))}
                </div>
              ) : (
                <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-4 py-6 text-center text-xs text-slate-600">
                  No CoSMoN ensembles or CFO datasets reported by the catalog
                  bridge.
                </div>
              )}
            </div>
          </section>
        </>
      )}

      {confirmingOperation && confirmingOperation.plan ? (
        <ApproveSubmitModal
          operation={confirmingOperation}
          plan={confirmingOperation.plan}
          submitting={submittingPlan}
          error={submitError}
          onCancel={() => setConfirmingOperationId(null)}
          onConfirm={() => void handleConfirmSubmit()}
        />
      ) : null}
    </div>
  );
}
