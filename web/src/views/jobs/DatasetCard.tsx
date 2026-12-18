import type { DatasetRecord, DatasetVisibility } from "../../api/types";
import { truncateToken } from "./JobDisplay";

const VISIBILITY_STYLES: Record<DatasetVisibility, string> = {
  private: "border-slate-300 bg-slate-100 text-slate-700",
  collaboration: "border-iri-200 bg-iri-50 text-iri-700",
  public: "border-emerald-200 bg-emerald-50 text-emerald-800",
};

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

export function DatasetCard({ dataset }: { dataset: DatasetRecord }) {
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
