import type { OperationValidationState, ValidationCheck } from "../../api/types";

const CANONICAL_CHECKS: ReadonlyArray<{ name: string; label: string }> = [
  { name: "compatibility_fingerprint", label: "Build & dataset compatibility fingerprint" },
  { name: "artifact_checksums", label: "Staged & output artifact SHA-256 checksums" },
  { name: "hmc_acceptance_and_dh", label: "HMC Metropolis acceptance & |ΔH| bounds" },
  { name: "numeric_stability", label: "Plaquette, Q_top & benchmark NaN/Inf scan" },
];

function formatCheckValue(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "—";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

export function ValidationScorecard({
  operationId,
  validation,
}: {
  operationId: string | null;
  validation: OperationValidationState | null;
}) {
  const reportedChecks = Array.isArray(validation?.checks) ? validation.checks : [];
  const checksByName = new Map<string, ValidationCheck>(
    reportedChecks.map((check) => [check.name, check]),
  );

  const orderedEntries: Array<{
    name: string;
    label: string;
    check: ValidationCheck | null;
  }> = CANONICAL_CHECKS.map((canonical) => ({
    name: canonical.name,
    label: canonical.label,
    check: checksByName.get(canonical.name) ?? null,
  }));

  for (const extra of reportedChecks) {
    if (!CANONICAL_CHECKS.some((c) => c.name === extra.name)) {
      orderedEntries.push({ name: extra.name, label: extra.name, check: extra });
    }
  }

  const passedCount = reportedChecks.filter((c) => c.passed).length;

  return (
    <section
      role="region"
      aria-label="Validation Gate Scorecard"
      className="rounded-xl border border-slate-200/90 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-200/80 px-5 py-4">
        <div>
          <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
            Validation Gate Scorecard
          </h3>
          <p className="mt-0.5 font-mono text-xs text-slate-500">
            {validation?.validation_id
              ? `${validation.validation_id} · op:${validation.operation_id ?? operationId ?? "—"}`
              : operationId
                ? `Operation ${operationId}`
                : "No operation selected"}
            {validation?.dataset_id ? ` · ds:${validation.dataset_id}` : ""}
          </p>
        </div>

        <div className="flex items-center gap-2">
          {reportedChecks.length > 0 ? (
            <span className="cfo-tabular font-mono text-xs text-slate-500">
              {passedCount}/{reportedChecks.length} checks passed
            </span>
          ) : null}
          {validation === null ? (
            <span className="inline-flex items-center rounded-full border border-slate-300 bg-slate-100 px-2.5 py-0.5 font-mono text-xs font-semibold text-slate-700">
              NOT RUN
            </span>
          ) : (
            <span
              className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 font-mono text-xs font-semibold ${
                validation.passed
                  ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                  : "border-rose-200 bg-rose-50 text-rose-800"
              }`}
            >
              <span
                className={`h-1.5 w-1.5 rounded-full ${
                  validation.passed ? "bg-emerald-500" : "bg-rose-500"
                }`}
                aria-hidden="true"
              />
              <span>{validation.passed ? "PASSED" : "FAILED"}</span>
            </span>
          )}
        </div>
      </div>

      <div className="p-5">
        {validation === null ? (
          <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-4 py-4 text-xs text-slate-600">
            Validation gates execute automatically when an operation reaches{" "}
            <code className="font-mono text-obsidian-900">COMPLETED</code> and syncs
            its <code className="font-mono">.cfo_spool/</code> payload.
          </div>
        ) : (
          <ul className="space-y-2.5">
            {orderedEntries.map(({ name, label, check }) => {
              const statusTone = !check
                ? "border-slate-200 bg-slate-50/70"
                : check.passed
                  ? "border-emerald-200/80 bg-emerald-50/40"
                  : "border-rose-200 bg-rose-50/60";
              return (
                <li
                  key={name}
                  className={`flex flex-wrap items-start justify-between gap-3 rounded-lg border p-3.5 ${statusTone}`}
                >
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="font-mono text-xs font-semibold text-obsidian-950">
                        {name}
                      </span>
                      <span className="text-[11px] text-slate-500">· {label}</span>
                    </div>
                    {check ? (
                      <>
                        <p className="mt-1 text-xs text-slate-700">{check.message}</p>
                        <p className="cfo-tabular mt-1 font-mono text-[11px] text-slate-500">
                          observed:{" "}
                          <span className="font-medium text-obsidian-900">
                            {formatCheckValue(check.observed)}
                          </span>{" "}
                          · threshold:{" "}
                          <span className="font-medium text-obsidian-900">
                            {formatCheckValue(check.threshold)}
                          </span>
                        </p>
                      </>
                    ) : (
                      <p className="mt-1 text-xs text-slate-500">
                        Check detail not recorded in summary report.
                      </p>
                    )}
                  </div>

                  <span
                    className={`shrink-0 rounded-full border px-2.5 py-0.5 font-mono text-[11px] font-semibold ${
                      !check
                        ? "border-slate-300 bg-white text-slate-600"
                        : check.passed
                          ? "border-emerald-300 bg-emerald-100 text-emerald-900"
                          : "border-rose-300 bg-rose-100 text-rose-900"
                    }`}
                  >
                    {!check ? "N/A" : check.passed ? "PASS" : "FAIL"}
                  </span>
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </section>
  );
}
