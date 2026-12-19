import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, fetchDatasets, fetchPublishPreview } from "../api/client";
import type { DatasetRecord, PublishPreviewResponse } from "../api/types";
import { PreflightBanner } from "./publish/PreflightBanner";
import { PrivateSummaryPanel } from "./publish/PrivateSummaryPanel";
import { PublicBundlePanel } from "./publish/PublicBundlePanel";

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
  return Number.isNaN(parsed.getTime())
    ? iso
    : `${parsed.toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function pickInitialDatasetId(datasets: DatasetRecord[]): string | null {
  return (
    datasets.find(
      (ds) =>
        ds.visibility === "collaboration" || ds.workspace.toLowerCase().includes("cosmon"),
    )?.dataset_id ??
    datasets.find((ds) => ds.legacy_ensemble_id === null)?.dataset_id ??
    datasets[0]?.dataset_id ??
    null
  );
}

function formatDatasetOptionLabel(dataset: DatasetRecord): string {
  const nickname =
    typeof dataset.domain_metadata?.nickname === "string" && dataset.domain_metadata.nickname
      ? ` · ${dataset.domain_metadata.nickname}`
      : "";
  return `${dataset.dataset_id} (${dataset.visibility} · ${dataset.workspace}${nickname})`;
}

export function PublishPreview() {
  const [datasets, setDatasets] = useState<DatasetRecord[]>([]);
  const [selectedDatasetId, setSelectedDatasetId] = useState<string | null>(null);
  const [datasetsLoading, setDatasetsLoading] = useState(true);
  const [datasetsError, setDatasetsError] = useState<string | null>(null);

  const [preview, setPreview] = useState<PublishPreviewResponse | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const [reloadKey, setReloadKey] = useState(0);

  const [refreshing, setRefreshing] = useState(false);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);

  const datasetsAbortRef = useRef<AbortController | null>(null);
  const previewAbortRef = useRef<AbortController | null>(null);

  const loadDatasets = useCallback(async (isRefresh: boolean) => {
    datasetsAbortRef.current?.abort();
    const controller = new AbortController();
    datasetsAbortRef.current = controller;

    if (isRefresh) setRefreshing(true);
    else setDatasetsLoading(true);
    setDatasetsError(null);

    try {
      const payload = await fetchDatasets({ include_cosmon: true }, controller.signal);
      const list = Array.isArray(payload.datasets) ? payload.datasets : [];
      setDatasets(list);
      setSelectedDatasetId((prev) =>
        prev && list.some((ds) => ds.dataset_id === prev) ? prev : pickInitialDatasetId(list),
      );
      setLastSyncedAt(new Date().toISOString());
    } catch (err: unknown) {
      if (!isAbortError(err)) {
        setDatasetsError(errorText(err, "Unable to load datasets for publish preview."));
      }
    } finally {
      if (datasetsAbortRef.current === controller) {
        setDatasetsLoading(false);
        setRefreshing(false);
      }
    }
  }, []);

  useEffect(() => {
    void loadDatasets(false);
    return () => {
      datasetsAbortRef.current?.abort();
      previewAbortRef.current?.abort();
    };
  }, [loadDatasets]);

  useEffect(() => {
    previewAbortRef.current?.abort();
    if (!selectedDatasetId) {
      setPreview(null);
      setPreviewError(null);
      setPreviewLoading(false);
      return;
    }

    const controller = new AbortController();
    previewAbortRef.current = controller;
    setPreviewLoading(true);
    setPreviewError(null);

    fetchPublishPreview(selectedDatasetId, controller.signal)
      .then((res) => {
        if (previewAbortRef.current === controller) {
          setPreview(res);
          setLastSyncedAt(new Date().toISOString());
        }
      })
      .catch((err: unknown) => {
        if (!isAbortError(err) && previewAbortRef.current === controller) {
          setPreview(null);
          setPreviewError(errorText(err, "Unable to generate AmSC publish preview."));
        }
      })
      .finally(() => {
        if (previewAbortRef.current === controller) setPreviewLoading(false);
      });

    return () => controller.abort();
  }, [selectedDatasetId, reloadKey]);

  const selectedDataset = useMemo(
    () => datasets.find((ds) => ds.dataset_id === selectedDatasetId) ?? null,
    [datasets, selectedDatasetId],
  );

  const handleRefresh = async () => {
    await loadDatasets(true);
    if (selectedDatasetId) setReloadKey((k) => k + 1);
  };

  return (
    <div className="space-y-6" aria-busy={datasetsLoading || previewLoading || refreshing}>
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-[11px] font-semibold uppercase tracking-[0.12em] text-iri-700">
            Open Science &amp; Redaction · View 5
          </p>
          <h2 className="mt-1 text-2xl font-semibold tracking-tight text-obsidian-950">
            Private-to-AmSC / ILDG 2.0 Publish Preview
          </h2>
          <p className="mt-1 max-w-2xl text-sm text-slate-600">
            Audit private collaboration metadata against its redacted AmSC / ILDG 2.0 public bundle,
            verifying zero internal CFS, PSCRATCH, HPSS, username, or allocation leakage.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {lastSyncedAt ? (
            <span className="cfo-tabular font-mono text-xs text-slate-500">
              Synced {formatUtc(lastSyncedAt)}
            </span>
          ) : null}
          <button
            type="button"
            onClick={() => void handleRefresh()}
            disabled={datasetsLoading || previewLoading || refreshing}
            className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-xs font-semibold text-obsidian-900 shadow-sm hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {refreshing || previewLoading ? "Refreshing…" : "Refresh"}
          </button>
        </div>
      </div>

      <div role="note" aria-label="Offline preview notice" className="flex flex-wrap items-center gap-2 rounded-xl border border-iri-200 bg-iri-50/70 px-4 py-3 text-xs text-obsidian-900">
        <span className="rounded border border-iri-200 bg-white px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wide text-iri-700">
          Offline Preview Only
        </span>
        <span>
          <code className="font-mono font-semibold text-obsidian-950">amsc-ildg-2.0-preview</code>{" "}
          runs local redaction and pre-flight validation only — zero live AmSC upload or external
          archive write is performed from this screen.
        </span>
      </div>

      <section role="region" aria-label="Dataset Selector" className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-panel">
        {datasetsError ? (
          <div role="alert" className="flex flex-wrap items-center justify-between gap-3 text-xs text-rose-900">
            <span>Unable to load datasets: {datasetsError}</span>
            <button type="button" onClick={() => void loadDatasets(false)} className="rounded-md border border-rose-300 bg-white px-2.5 py-1 font-semibold text-rose-900 hover:bg-rose-50">
              Retry
            </button>
          </div>
        ) : datasets.length === 0 && !datasetsLoading ? (
          <p className="text-xs text-slate-600">
            No catalog or CoSMoN datasets available to preview yet.
          </p>
        ) : (
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2.5">
              <label htmlFor="publish-dataset-select" className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
                Target Dataset
              </label>
              <select
                id="publish-dataset-select"
                aria-label="Select dataset"
                value={selectedDatasetId ?? ""}
                onChange={(e) => setSelectedDatasetId(e.target.value || null)}
                disabled={datasetsLoading}
                className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 font-mono text-xs text-obsidian-950 focus:border-iri-600 focus:outline-none disabled:opacity-60"
              >
                {datasets.map((ds) => (
                  <option key={ds.dataset_id} value={ds.dataset_id}>
                    {formatDatasetOptionLabel(ds)}
                  </option>
                ))}
              </select>
              {selectedDataset ? (
                <span className="rounded border border-slate-200 bg-slate-50 px-2 py-0.5 font-mono text-[11px] text-slate-600">
                  {selectedDataset.pack_schema}
                </span>
              ) : null}
            </div>

            <div className="flex flex-wrap gap-1.5">
              {datasets.slice(0, 6).map((ds) => (
                <button
                  key={ds.dataset_id}
                  type="button"
                  aria-pressed={ds.dataset_id === selectedDatasetId}
                  onClick={() => setSelectedDatasetId(ds.dataset_id)}
                  className={`rounded-md border px-2.5 py-1 font-mono text-[11px] transition-colors ${
                    ds.dataset_id === selectedDatasetId
                      ? "border-iri-600 bg-iri-50 font-semibold text-iri-700"
                      : "border-slate-200 bg-slate-50 text-slate-700 hover:bg-white"
                  }`}
                >
                  {ds.dataset_id}
                </button>
              ))}
            </div>
          </div>
        )}
      </section>

      {datasetsLoading || (previewLoading && !preview) ? (
        <div role="status" aria-label="Loading AmSC publish preview" className="space-y-4">
          <div className="h-36 animate-pulse rounded-xl border border-slate-200 bg-white p-5" />
          <div className="grid grid-cols-1 gap-6 xl:grid-cols-2">
            <div className="h-96 animate-pulse rounded-xl border border-slate-200 bg-white p-5" />
            <div className="h-96 animate-pulse rounded-xl border border-slate-200 bg-white p-5" />
          </div>
        </div>
      ) : previewError ? (
        <section role="alert" className="rounded-xl border border-rose-200 bg-white p-6 shadow-panel">
          <p className="text-xs font-semibold uppercase tracking-[0.08em] text-rose-700">
            Publish Preview Unavailable
          </p>
          <p className="mt-1 font-mono text-xs text-slate-600">{previewError}</p>
          <button type="button" onClick={() => setReloadKey((k) => k + 1)} className="mt-4 rounded-lg bg-obsidian-900 px-4 py-2 text-xs font-semibold text-white hover:bg-obsidian-800">
            Retry preview
          </button>
        </section>
      ) : preview ? (
        <>
          <PreflightBanner preview={preview} />
          <div className="grid grid-cols-1 items-start gap-6 xl:grid-cols-2">
            <PrivateSummaryPanel summary={preview.private_summary} redactedFields={preview.redacted_fields} />
            <PublicBundlePanel bundle={preview.public_bundle} redactedFields={preview.redacted_fields} readyToPublish={preview.ready_to_publish} />
          </div>
        </>
      ) : null}
    </div>
  );
}
