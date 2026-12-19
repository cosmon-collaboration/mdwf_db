import type { PublishPreviewResponse } from "../../api/types";

export function PreflightBanner({ preview }: { preview: PublishPreviewResponse }) {
  const { private_summary: priv, public_bundle: bundle, ready_to_publish: ready } = preview;
  const checks = Array.isArray(bundle.pre_flight_checks) ? bundle.pre_flight_checks : [];
  const passedCount = checks.filter((check) => check.passed).length;
  const failedCount = checks.length - passedCount;
  const redactedFields = Array.from(
    new Set([...(preview.redacted_fields ?? []), ...(bundle.redacted_fields ?? [])]),
  );

  return (
    <section
      role="region"
      aria-label="Publish Pre-flight Readiness"
      className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-4 rounded-t-xl border-b border-slate-200/80 bg-obsidian-950 px-5 py-4 text-slate-100">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="rounded border border-sky-400/30 bg-sky-400/10 px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-sky-200">
              Pre-flight Gate
            </span>
            <span className="rounded border border-obsidian-700 bg-obsidian-900 px-2 py-0.5 font-mono text-[11px] text-slate-200">
              {bundle.schema_standard}
            </span>
            <span className="font-mono text-[11px] text-slate-400">
              {priv.dataset_id}
            </span>
          </div>
          <h3 className="mt-2 text-base font-semibold tracking-tight text-white">
            {ready
              ? "Dataset passed AmSC / ILDG 2.0 redaction and validation pre-flight"
              : "Publish preview blocked — pre-flight requirements not yet satisfied"}
          </h3>
          <p className="mt-0.5 text-xs text-slate-300">
            {ready
              ? "All internal facility paths, usernames, and allocation IDs are scrubbed from the public bundle preview."
              : "Resolve failing pre-flight checks (such as attaching a passing physics ValidationReport) before publishing."}
          </p>
        </div>

        <div
          className={`inline-flex shrink-0 items-center gap-2 rounded-full border px-3.5 py-1.5 font-mono text-xs font-semibold ${
            ready
              ? "border-emerald-400/40 bg-emerald-400/15 text-emerald-200"
              : "border-rose-400/40 bg-rose-400/15 text-rose-200"
          }`}
        >
          <span
            className={`h-2 w-2 rounded-full ${ready ? "bg-emerald-400" : "bg-rose-400"}`}
            aria-hidden="true"
          />
          <span>{ready ? "READY TO PUBLISH" : "BLOCKED"}</span>
        </div>
      </div>

      <div className="space-y-4 p-5">
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="cfo-tabular inline-flex items-center gap-1.5 rounded-full border border-emerald-200 bg-emerald-50 px-2.5 py-1 font-mono text-[11px] font-semibold text-emerald-900">
            {redactedFields.length}{" "}
            {redactedFields.length === 1 ? "redacted field" : "redacted fields"} stripped
          </span>
          <span className="cfo-tabular inline-flex items-center gap-1.5 rounded-full border border-amber-200 bg-amber-50 px-2.5 py-1 font-mono text-[11px] font-medium text-amber-900">
            {priv.internal_paths.length}{" "}
            {priv.internal_paths.length === 1 ? "internal path" : "internal paths"}
          </span>
          <span className="cfo-tabular inline-flex items-center gap-1.5 rounded-full border border-amber-200 bg-amber-50 px-2.5 py-1 font-mono text-[11px] font-medium text-amber-900">
            {priv.accounts.length}{" "}
            {priv.accounts.length === 1 ? "allocation" : "allocations"} · {priv.usernames.length}{" "}
            {priv.usernames.length === 1 ? "username" : "usernames"}
          </span>
          <span className="cfo-tabular inline-flex items-center gap-1.5 rounded-full border border-slate-200 bg-slate-50 px-2.5 py-1 font-mono text-[11px] font-medium text-slate-700">
            {priv.validated_operation_count}/{priv.operation_count} validated ops
          </span>
          <span
            className={`cfo-tabular inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 font-mono text-[11px] font-semibold ${
              failedCount === 0 && checks.length > 0
                ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                : "border-rose-200 bg-rose-50 text-rose-800"
            }`}
          >
            {passedCount}/{checks.length} checks passed
          </span>
        </div>

        <div>
          <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Pre-flight Check Breakdown
          </p>
          {checks.length === 0 ? (
            <p className="mt-2 rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-3.5 py-3 text-xs text-slate-600">
              No pre-flight checks were reported for this dataset.
            </p>
          ) : (
            <ul className="mt-2 grid grid-cols-1 gap-2.5 md:grid-cols-2">
              {checks.map((check) => (
                <li
                  key={check.name}
                  className={`flex items-start justify-between gap-3 rounded-lg border p-3 ${
                    check.passed
                      ? "border-emerald-200/80 bg-emerald-50/40"
                      : "border-rose-200 bg-rose-50/70"
                  }`}
                >
                  <div className="min-w-0 flex-1">
                    <p className="font-mono text-xs font-semibold text-obsidian-950">
                      {check.name}
                    </p>
                    <p className="mt-0.5 text-xs text-slate-700">{check.message}</p>
                  </div>
                  <span
                    className={`shrink-0 rounded-full border px-2 py-0.5 font-mono text-[10px] font-semibold ${
                      check.passed
                        ? "border-emerald-300 bg-emerald-100 text-emerald-900"
                        : "border-rose-300 bg-rose-100 text-rose-900"
                    }`}
                  >
                    {check.passed ? "PASS" : "FAIL"}
                  </span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </section>
  );
}
