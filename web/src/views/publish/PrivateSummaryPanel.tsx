import type { PrivateDatasetSummary } from "../../api/types";

function formatMetadataValue(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "—";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

export function PrivateSummaryPanel({
  summary,
  redactedFields,
}: {
  summary: PrivateDatasetSummary;
  redactedFields: string[];
}) {
  const redactedSet = new Set(redactedFields);
  const metadataEntries = Object.entries(summary.domain_metadata ?? {});

  return (
    <section
      role="region"
      aria-label="Private Collaboration Record"
      className="rounded-xl border border-amber-200/90 bg-white shadow-panel"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 rounded-t-xl border-b border-amber-200/80 bg-amber-50/70 px-5 py-4">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="rounded border border-amber-300 bg-amber-100 px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-amber-900">
              Private Collaboration Record
            </span>
            <span className="rounded border border-amber-200 bg-white px-2 py-0.5 font-mono text-[10px] font-semibold uppercase text-amber-900">
              {summary.visibility}
            </span>
          </div>
          <h3 className="mt-2 truncate text-base font-semibold tracking-tight text-obsidian-950">
            {summary.name || summary.dataset_id}
          </h3>
          <p className="mt-0.5 font-mono text-xs text-slate-600">
            {summary.dataset_id} · workspace:{summary.workspace} · {summary.pack_schema}
          </p>
        </div>

        <div className="text-right font-mono text-[11px] text-slate-600">
          <div>{summary.domain_scheme}</div>
          <div className="mt-0.5 truncate text-[10px] text-slate-500">
            fp:{summary.compatibility_fingerprint}
          </div>
        </div>
      </div>

      <div className="space-y-5 p-5">
        <div className="grid grid-cols-3 gap-3">
          <div className="rounded-lg border border-slate-200 bg-slate-50/70 px-3 py-2.5">
            <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Operations
            </p>
            <p className="cfo-tabular mt-1 font-mono text-lg font-semibold text-obsidian-950">
              {summary.operation_count}
            </p>
          </div>
          <div className="rounded-lg border border-slate-200 bg-slate-50/70 px-3 py-2.5">
            <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Validated
            </p>
            <p className="cfo-tabular mt-1 font-mono text-lg font-semibold text-obsidian-950">
              {summary.validated_operation_count}
            </p>
          </div>
          <div className="rounded-lg border border-slate-200 bg-slate-50/70 px-3 py-2.5">
            <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-slate-500">
              Locations
            </p>
            <p className="cfo-tabular mt-1 font-mono text-lg font-semibold text-obsidian-950">
              {summary.locations.length}
            </p>
          </div>
        </div>

        <div className="space-y-3.5 rounded-lg border border-amber-200 bg-amber-50/60 p-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-amber-900">
              Sensitive Facility Identifiers (Stripped on Export)
            </h4>
            <span className="rounded border border-amber-300 bg-white px-2 py-0.5 font-mono text-[10px] font-semibold text-amber-900">
              INTERNAL ONLY
            </span>
          </div>

          <div>
            <p className="text-[11px] font-semibold text-amber-900">
              Internal Paths (CFS / PSCRATCH / HPSS / Lustre)
            </p>
            {summary.internal_paths.length > 0 ? (
              <ul className="mt-1.5 space-y-1.5">
                {summary.internal_paths.map((path) => (
                  <li
                    key={path}
                    className="break-all rounded-md border border-amber-200 bg-amber-50 px-2.5 py-1.5 font-mono text-[11px] font-medium text-amber-900"
                  >
                    {path}
                  </li>
                ))}
              </ul>
            ) : (
              <p className="mt-1 text-xs text-slate-600">No internal paths detected.</p>
            )}
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div>
              <p className="text-[11px] font-semibold text-amber-900">
                SLURM / IRI Allocation IDs
              </p>
              {summary.accounts.length > 0 ? (
                <div className="mt-1.5 flex flex-wrap gap-1.5">
                  {summary.accounts.map((account) => (
                    <span
                      key={account}
                      className="rounded-md border border-amber-200 bg-amber-50 px-2.5 py-1 font-mono text-[11px] font-semibold text-amber-900"
                    >
                      {account}
                    </span>
                  ))}
                </div>
              ) : (
                <p className="mt-1 text-xs text-slate-600">None recorded.</p>
              )}
            </div>

            <div>
              <p className="text-[11px] font-semibold text-amber-900">
                Unix Usernames
              </p>
              {summary.usernames.length > 0 ? (
                <div className="mt-1.5 flex flex-wrap gap-1.5">
                  {summary.usernames.map((username) => (
                    <span
                      key={username}
                      className="rounded-md border border-amber-200 bg-amber-50 px-2.5 py-1 font-mono text-[11px] font-semibold text-amber-900"
                    >
                      {username}
                    </span>
                  ))}
                </div>
              ) : (
                <p className="mt-1 text-xs text-slate-600">None recorded.</p>
              )}
            </div>
          </div>
        </div>

        <div>
          <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Facility Storage Locations ({summary.locations.length})
          </h4>
          {summary.locations.length > 0 ? (
            <ul className="mt-2 space-y-2">
              {summary.locations.map((loc) => {
                const isPublic = loc.tier === "AMSC_PUBLIC";
                return (
                  <li
                    key={`${loc.site_id}-${loc.tier}-${loc.uri}`}
                    className={`rounded-lg border p-3 text-xs ${
                      isPublic
                        ? "border-emerald-200 bg-emerald-50/40"
                        : "border-amber-200/80 bg-amber-50/40"
                    }`}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2 font-mono text-[11px]">
                      <span className="font-semibold text-obsidian-950">
                        {loc.site_id}:{loc.tier}
                      </span>
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="rounded border border-slate-200 bg-white px-1.5 py-0.5 text-[10px] text-slate-600">
                          {loc.access_mode}
                        </span>
                        {loc.is_primary ? (
                          <span className="rounded border border-slate-200 bg-white px-1.5 py-0.5 text-[10px] font-semibold text-obsidian-900">
                            PRIMARY
                          </span>
                        ) : null}
                        <span
                          className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold ${
                            isPublic
                              ? "border-emerald-200 bg-emerald-50 text-emerald-900"
                              : "border-amber-200 bg-amber-50 text-amber-900"
                          }`}
                        >
                          {isPublic ? "PUBLIC" : "EXCLUDED"}
                        </span>
                      </div>
                    </div>
                    <p className="mt-1 break-all font-mono text-[11px] text-amber-900">
                      {loc.uri}
                    </p>
                    {loc.root_relative_path ? (
                      <p className="mt-0.5 break-all font-mono text-[10px] text-slate-500">
                        rel: {loc.root_relative_path}
                      </p>
                    ) : null}
                  </li>
                );
              })}
            </ul>
          ) : (
            <p className="mt-2 text-xs text-slate-500">No storage locations attached.</p>
          )}
        </div>

        <div>
          <h4 className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Raw Domain Metadata
          </h4>
          {metadataEntries.length > 0 ? (
            <dl className="mt-2 divide-y divide-slate-100 rounded-lg border border-slate-200 bg-slate-50/50 text-xs">
              {metadataEntries.map(([key, value]) => {
                const isRedacted =
                  redactedSet.has(`domain_metadata.${key}`) || redactedSet.has(key);
                return (
                  <div
                    key={key}
                    className={`flex flex-wrap items-baseline justify-between gap-2 px-3 py-2 font-mono text-[11px] ${
                      isRedacted ? "bg-amber-50/80" : ""
                    }`}
                  >
                    <dt className="flex items-center gap-1.5 font-semibold text-obsidian-900">
                      <span>{key}</span>
                      {isRedacted ? (
                        <span className="rounded border border-amber-200 bg-amber-100 px-1.5 py-0.5 text-[9px] font-semibold text-amber-900">
                          SCRUBBED
                        </span>
                      ) : null}
                    </dt>
                    <dd
                      className={`break-all text-right ${
                        isRedacted ? "text-amber-900" : "text-slate-700"
                      }`}
                    >
                      {formatMetadataValue(value)}
                    </dd>
                  </div>
                );
              })}
            </dl>
          ) : (
            <p className="mt-2 text-xs text-slate-500">No domain metadata recorded.</p>
          )}
        </div>
      </div>
    </section>
  );
}
