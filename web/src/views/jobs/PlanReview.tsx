import { useEffect } from "react";
import type { JobPlan, OperationRecord, StageItemKind } from "../../api/types";
import { JobStateBadge } from "./JobDisplay";

const STAGE_KIND_STYLES: Record<StageItemKind, string> = {
  script: "border-iri-200 bg-iri-50 text-iri-700",
  input: "border-amber-200 bg-amber-50 text-amber-800",
  manifest: "border-emerald-200 bg-emerald-50 text-emerald-800",
  source: "border-slate-200 bg-slate-100 text-slate-700",
};

function formatByteSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

export function PlanInspectorDrawer({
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

export function ApproveSubmitModal({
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
