import type { EventRecord, EventSource } from "../../api/types";

export type EventSourceFilter = "all" | EventSource;

const SOURCE_STYLES: Record<EventSource, string> = {
  mcp: "border-iri-200 bg-iri-50 text-iri-700",
  spool: "border-emerald-200 bg-emerald-50 text-emerald-800",
};

function formatUtcTimestamp(iso: string): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) return iso;
  return `${parsed.toISOString().slice(11, 19)} UTC`;
}

function summarizePayload(payload: Record<string, unknown>): Array<[string, string]> {
  return Object.entries(payload ?? {})
    .slice(0, 4)
    .map(([key, value]) => {
      if (value === null || value === undefined) return [key, "null"];
      if (typeof value === "object") return [key, JSON.stringify(value)];
      return [key, String(value)];
    });
}

export function ActivityFeed({
  events,
  sourceFilter,
  loading,
  refreshing,
  error,
  knownOperationIds,
  onSourceChange,
  onRefresh,
  onSelectOperation,
}: {
  events: EventRecord[];
  sourceFilter: EventSourceFilter;
  loading: boolean;
  refreshing: boolean;
  error: string | null;
  knownOperationIds: Set<string>;
  onSourceChange: (source: EventSourceFilter) => void;
  onRefresh: () => void;
  onSelectOperation: (operationId: string) => void;
}) {
  const visibleEvents =
    sourceFilter === "all"
      ? events
      : events.filter((event) => event.source === sourceFilter);

  return (
    <section
      role="region"
      aria-label="Live MCP & Spool Activity Feed"
      className="flex flex-col rounded-xl border border-slate-200/90 bg-white shadow-panel"
    >
      <div className="space-y-3 border-b border-slate-200/80 px-5 py-4">
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div>
            <h3 className="text-base font-semibold tracking-tight text-obsidian-950">
              MCP &amp; Spool Activity Feed
            </h3>
            <p className="mt-0.5 text-xs text-slate-500">
              Live telemetry from <code className="font-mono">GET /api/v1/events</code>
            </p>
          </div>
          <button
            type="button"
            disabled={loading || refreshing}
            onClick={onRefresh}
            className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-semibold text-obsidian-900 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {refreshing ? "Refreshing…" : "Refresh Feed"}
          </button>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="inline-flex rounded-lg border border-slate-200 bg-slate-50 p-0.5 text-xs" role="group" aria-label="Filter telemetry by source">
            {(
              [
                ["all", "All"],
                ["mcp", "MCP"],
                ["spool", "Spool"],
              ] as const
            ).map(([value, label]) => (
              <button
                key={value}
                type="button"
                aria-pressed={sourceFilter === value}
                onClick={() => onSourceChange(value)}
                className={`rounded-md px-2.5 py-1 font-semibold transition-colors ${
                  sourceFilter === value
                    ? "bg-obsidian-900 text-white shadow-sm"
                    : "text-slate-600 hover:text-obsidian-950"
                }`}
              >
                {label}
              </button>
            ))}
          </div>
          <span className="cfo-tabular font-mono text-[11px] text-slate-500">
            {visibleEvents.length} {visibleEvents.length === 1 ? "event" : "events"}
          </span>
        </div>
      </div>

      <div className="flex-1 p-4">
        {loading ? (
          <div role="status" aria-label="Loading activity feed" className="space-y-2.5">
            {[0, 1, 2].map((slot) => (
              <div key={slot} className="h-16 animate-pulse rounded-lg bg-slate-100" />
            ))}
          </div>
        ) : error ? (
          <div role="alert" className="rounded-lg border border-rose-200 bg-rose-50 p-3.5 text-xs text-rose-900">
            <p className="font-semibold">Unable to load activity feed</p>
            <p className="mt-0.5 font-mono text-[11px]">{error}</p>
            <button type="button" onClick={onRefresh} className="mt-2.5 rounded border border-rose-300 bg-white px-2.5 py-1 text-[11px] font-semibold text-rose-900 hover:bg-rose-100">
              Retry
            </button>
          </div>
        ) : visibleEvents.length === 0 ? (
          <div className="rounded-lg border border-dashed border-slate-200 bg-slate-50/70 px-4 py-6 text-center text-xs text-slate-500">
            No {sourceFilter === "all" ? "MCP or spool" : sourceFilter.toUpperCase()} events recorded yet.
          </div>
        ) : (
          <ul className="space-y-2.5">
            {visibleEvents.map((event) => {
              const payloadItems = summarizePayload(event.payload);
              const canJump = Boolean(event.operation_id && knownOperationIds.has(event.operation_id));
              return (
                <li
                  key={event.event_id}
                  className="rounded-lg border border-slate-200/90 bg-slate-50/60 p-3 text-xs transition-colors hover:border-slate-300 hover:bg-white"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className={`inline-flex items-center rounded border px-1.5 py-0.5 font-mono text-[10px] font-bold uppercase ${SOURCE_STYLES[event.source]}`}>
                        {event.source}
                      </span>
                      <span className="font-mono font-semibold text-obsidian-950">
                        {event.event_type}
                      </span>
                    </div>
                    <span className="cfo-tabular font-mono text-[10px] text-slate-500">
                      {formatUtcTimestamp(event.created_at)}
                    </span>
                  </div>

                  <div className="mt-1.5 flex flex-wrap items-center gap-1.5 font-mono text-[11px]">
                    {event.site_id ? (
                      <span className="rounded border border-slate-200 bg-white px-1.5 py-0.5 text-slate-700">
                        {event.site_id}
                      </span>
                    ) : null}
                    {event.operation_id ? (
                      canJump ? (
                        <button
                          type="button"
                          onClick={() => onSelectOperation(event.operation_id!)}
                          className="rounded border border-iri-200 bg-iri-50 px-1.5 py-0.5 text-iri-700 hover:bg-iri-100"
                        >
                          op:{event.operation_id}
                        </button>
                      ) : (
                        <span className="rounded border border-slate-200 bg-white px-1.5 py-0.5 text-slate-600">
                          op:{event.operation_id}
                        </span>
                      )
                    ) : null}
                  </div>

                  {payloadItems.length > 0 ? (
                    <div className="mt-2 flex flex-wrap gap-1.5 font-mono text-[10px]">
                      {payloadItems.map(([key, value]) => (
                        <span key={key} className="rounded bg-white px-1.5 py-0.5 text-slate-600 ring-1 ring-inset ring-slate-200">
                          <span className="text-slate-400">{key}=</span>
                          <span className="text-obsidian-900">{value}</span>
                        </span>
                      ))}
                    </div>
                  ) : null}
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </section>
  );
}
