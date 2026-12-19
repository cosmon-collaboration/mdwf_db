import { useEffect, useMemo, useRef, useState } from "react";
import type { AmscPublicBundle } from "../../api/types";

function formatParam(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "—";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

export function PublicBundlePanel({
  bundle,
  redactedFields,
  readyToPublish,
}: {
  bundle: AmscPublicBundle;
  redactedFields: string[];
  readyToPublish: boolean;
}) {
  const [copied, setCopied] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);
  const copyTimerRef = useRef<number | null>(null);

  const formattedJson = useMemo(() => JSON.stringify(bundle, null, 2), [bundle]);
  const allRedactedFields = useMemo(
    () => Array.from(new Set([...(redactedFields ?? []), ...(bundle.redacted_fields ?? [])])),
    [redactedFields, bundle.redacted_fields],
  );

  useEffect(() => {
    setCopied(false);
    setCopyError(null);
    return () => {
      if (copyTimerRef.current !== null) window.clearTimeout(copyTimerRef.current);
    };
  }, [bundle.dataset_id, formattedJson]);

  const handleCopyJson = async () => {
    if (copyTimerRef.current !== null) {
      window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = null;
    }
    setCopyError(null);

    if (!navigator.clipboard || typeof navigator.clipboard.writeText !== "function") {
      setCopyError("Clipboard API unavailable — copy directly from the JSON preview below.");
      return;
    }
    try {
      await navigator.clipboard.writeText(formattedJson);
      setCopied(true);
      copyTimerRef.current = window.setTimeout(() => {
        setCopied(false);
        copyTimerRef.current = null;
      }, 2200);
    } catch {
      setCopyError("Clipboard write blocked — copy directly from the JSON preview below.");
    }
  };

  const provenance = bundle.provenance_summary ?? {
    software_versions: [],
    build_fingerprints: [],
    validated_operation_ids: [],
  };

  return (
    <section role="region" aria-label="Redacted AmSC Public Bundle" className="rounded-xl border border-emerald-200/90 bg-white shadow-panel">
      <div className="flex flex-wrap items-start justify-between gap-3 rounded-t-xl border-b border-emerald-200/80 bg-emerald-50/70 px-5 py-4">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="rounded border border-emerald-300 bg-emerald-100 px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-emerald-900">
              Redacted Public Bundle
            </span>
            <span className="rounded border border-emerald-200 bg-white px-2 py-0.5 font-mono text-[10px] font-semibold text-emerald-900">
              {bundle.schema_standard}
            </span>
          </div>
          <h3 className="mt-2 truncate text-base font-semibold tracking-tight text-obsidian-950">
            {bundle.name || bundle.dataset_id}
          </h3>
          <p className="mt-0.5 font-mono text-xs text-slate-600">
            {bundle.dataset_id} · {bundle.domain_scheme} · {bundle.pack_schema}
          </p>
        </div>

        <div className="flex shrink-0 flex-col items-end gap-1.5">
          <button
            type="button"
            onClick={() => void handleCopyJson()}
            className={`inline-flex items-center gap-1.5 rounded-lg px-3.5 py-2 text-xs font-semibold shadow-sm transition-colors ${
              copied ? "border border-emerald-300 bg-emerald-600 text-white" : "bg-obsidian-900 text-white hover:bg-obsidian-800"
            }`}
          >
            {copied ? "Copied JSON" : "Copy JSON"}
          </button>
          <span className="sr-only" role="status" aria-live="polite">
            {copied ? "Public bundle JSON copied to clipboard." : ""}
          </span>
        </div>
      </div>

      <div className="space-y-5 p-5">
        {copyError ? (
          <div role="alert" className="rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-900">
            {copyError}
          </div>
        ) : null}

        <div className="rounded-lg border border-emerald-200 bg-emerald-50/50 p-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-emerald-900">
              Stripped Private Field Paths ({allRedactedFields.length})
            </h4>
            <span className="rounded border border-emerald-200 bg-white px-2 py-0.5 font-mono text-[10px] font-semibold text-emerald-800">
              {readyToPublish ? "REDACTION READY" : "REDACTION PREVIEW"}
            </span>
          </div>
          {allRedactedFields.length > 0 ? (
            <div className="mt-2 flex flex-wrap gap-1.5">
              {allRedactedFields.map((field) => (
                <span key={field} className="inline-flex items-center gap-1 rounded-md border border-emerald-200 bg-white px-2 py-0.5 font-mono text-[11px] font-medium text-emerald-900">
                  <span className="text-emerald-600" aria-hidden="true">✓</span>
                  <span>{field}</span>
                </span>
              ))}
            </div>
          ) : (
            <p className="mt-1.5 text-xs text-slate-600">No private fields required redaction on this dataset.</p>
          )}
        </div>

        <div>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Validated Benchmarks ({bundle.validated_benchmarks.length})
            </h4>
            <span className="font-mono text-[11px] text-slate-500">fp:{bundle.compatibility_fingerprint}</span>
          </div>
          {bundle.validated_benchmarks.length > 0 ? (
            <ul className="mt-2 space-y-2.5">
              {bundle.validated_benchmarks.map((bench) => (
                <li key={bench.benchmark_id} className="rounded-lg border border-emerald-200/80 bg-emerald-50/30 p-3.5 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="font-mono font-semibold text-obsidian-950">
                      {bench.benchmark_id}{" "}
                      <span className="font-normal text-slate-500">· {bench.code_name} ({bench.problem_size})</span>
                    </span>
                    <span className="rounded-full border border-emerald-300 bg-emerald-100 px-2 py-0.5 font-mono text-[10px] font-semibold text-emerald-900">
                      VALIDATED · {bench.validation_id}
                    </span>
                  </div>
                  <div className="cfo-tabular mt-1.5 flex flex-wrap gap-x-4 gap-y-1 font-mono text-[11px] text-slate-700">
                    <span className="font-semibold text-emerald-900">{bench.throughput_gflops.toFixed(1)} GF/s</span>
                    <span>{bench.time_to_solution_s.toFixed(1)}s TTS</span>
                    <span>{bench.memory_hwm_gb.toFixed(1)} GB HWM</span>
                    <span>{bench.node_count}n · {bench.gpu_count} GPUs · {bench.solver_iterations} iters</span>
                  </div>
                  {Object.keys(bench.sanitized_params ?? {}).length > 0 ? (
                    <div className="mt-2 flex flex-wrap gap-1.5 font-mono text-[10px]">
                      {Object.entries(bench.sanitized_params).map(([k, v]) => (
                        <span key={k} className="rounded border border-slate-200 bg-white px-1.5 py-0.5 text-slate-700">
                          {k}={formatParam(v)}
                        </span>
                      ))}
                    </div>
                  ) : null}
                </li>
              ))}
            </ul>
          ) : (
            <div className="mt-2 rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-3.5 py-3 text-xs text-slate-600">
              {readyToPublish
                ? "No validated benchmark entries attached to this bundle."
                : "No validated benchmarks included yet — a passing ValidationReport is required to satisfy publish pre-flight."}
            </div>
          )}
        </div>

        <div className="rounded-lg border border-slate-200 bg-slate-50/60 p-3.5">
          <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Sanitized Provenance Summary
          </h4>
          <dl className="mt-2 space-y-2 text-xs">
            <div>
              <dt className="text-[11px] font-medium text-slate-500">Software Versions</dt>
              <dd className="mt-1 flex flex-wrap gap-1.5 font-mono text-[11px]">
                {provenance.software_versions.length > 0 ? (
                  provenance.software_versions.map((ver) => (
                    <span key={ver} className="rounded border border-emerald-200 bg-emerald-50 px-2 py-0.5 text-emerald-900">
                      {ver}
                    </span>
                  ))
                ) : (
                  <span className="text-slate-500">None recorded</span>
                )}
              </dd>
            </div>
            <div>
              <dt className="text-[11px] font-medium text-slate-500">Build Fingerprints</dt>
              <dd className="mt-1 flex flex-wrap gap-1.5 font-mono text-[11px]">
                {provenance.build_fingerprints.length > 0 ? (
                  provenance.build_fingerprints.map((fp) => (
                    <span key={fp} className="rounded border border-slate-200 bg-white px-2 py-0.5 text-obsidian-900">
                      {fp}
                    </span>
                  ))
                ) : (
                  <span className="text-slate-500">None recorded</span>
                )}
              </dd>
            </div>
            <div>
              <dt className="text-[11px] font-medium text-slate-500">Validated Operations</dt>
              <dd className="mt-1 flex flex-wrap gap-1.5 font-mono text-[11px]">
                {provenance.validated_operation_ids.length > 0 ? (
                  provenance.validated_operation_ids.map((opId) => (
                    <span key={opId} className="rounded border border-emerald-200 bg-white px-2 py-0.5 text-emerald-900">
                      {opId}
                    </span>
                  ))
                ) : (
                  <span className="text-slate-500">None validated</span>
                )}
              </dd>
            </div>
          </dl>
        </div>

        {bundle.public_locations.length > 0 ? (
          <div>
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Public AmSC Locations ({bundle.public_locations.length})
            </h4>
            <ul className="mt-1.5 space-y-1.5">
              {bundle.public_locations.map((loc) => (
                <li key={`${loc.site_id}-${loc.uri}`} className="break-all rounded-md border border-emerald-200 bg-emerald-50/50 px-2.5 py-1.5 font-mono text-[11px] text-emerald-900">
                  {loc.site_id}:{loc.tier} · {loc.uri}
                </li>
              ))}
            </ul>
          </div>
        ) : null}

        <div>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Formatted AmSC / ILDG 2.0 JSON Bundle
            </h4>
            <span className="cfo-tabular font-mono text-[11px] text-slate-500">
              {bundle.public_locations.length} public {bundle.public_locations.length === 1 ? "location" : "locations"} · {formattedJson.length.toLocaleString()} chars
            </span>
          </div>
          <pre
            aria-label="Public bundle JSON preview"
            className="mt-2 max-h-96 overflow-auto rounded-lg border border-obsidian-800 bg-obsidian-950 p-4 font-mono text-[11px] leading-relaxed text-emerald-100"
          >
            <code>{formattedJson}</code>
          </pre>
        </div>
      </div>
    </section>
  );
}
