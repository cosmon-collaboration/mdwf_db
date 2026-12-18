import { useEffect, useState } from "react";
import { fetchHealth } from "./api/client";
import type { HealthResponse } from "./api/types";
import {
  resolveWorkbenchPlugin,
  workbenchPlugins,
  type WorkbenchTabPlugin,
} from "./plugins";

function readPluginIdFromLocation(): string {
  if (typeof window === "undefined") {
    return "overview";
  }
  const segment = window.location.pathname
    .replace(/^\/+/, "")
    .split("/")[0]
    ?.trim();
  if (!segment) {
    return workbenchPlugins[0]?.id ?? "overview";
  }
  return resolveWorkbenchPlugin(segment).id;
}

function BrandMark() {
  return (
    <svg
      viewBox="0 0 32 32"
      fill="none"
      aria-hidden="true"
      className="h-8 w-8 shrink-0"
    >
      <rect
        x="1.5"
        y="1.5"
        width="29"
        height="29"
        rx="7"
        fill="#152842"
        stroke="#38bdf8"
        strokeOpacity="0.45"
        strokeWidth="1.25"
      />
      <path
        d="M9.5 11.5L16 8l6.5 3.5v9L16 24l-6.5-3.5v-9Z"
        stroke="#38bdf8"
        strokeWidth="1.5"
        strokeLinejoin="round"
      />
      <path
        d="M9.5 11.5L16 15l6.5-3.5M16 15v9"
        stroke="#7dd3fc"
        strokeOpacity="0.75"
        strokeWidth="1.35"
        strokeLinejoin="round"
      />
      <circle cx="16" cy="8" r="1.8" fill="#34d399" />
      <circle cx="22.5" cy="20.5" r="1.8" fill="#38bdf8" />
      <circle cx="9.5" cy="20.5" r="1.8" fill="#38bdf8" />
    </svg>
  );
}

export function App() {
  const [activeTabId, setActiveTabId] = useState<string>(
    readPluginIdFromLocation,
  );
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [healthError, setHealthError] = useState<boolean>(false);

  useEffect(() => {
    const handlePopState = () => {
      setActiveTabId(readPluginIdFromLocation());
    };
    window.addEventListener("popstate", handlePopState);
    return () => window.removeEventListener("popstate", handlePopState);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    fetchHealth(controller.signal)
      .then((payload) => {
        setHealth(payload);
        setHealthError(false);
      })
      .catch((err: unknown) => {
        if (
          (err instanceof DOMException || err instanceof Error) &&
          err.name === "AbortError"
        ) {
          return;
        }
        setHealthError(true);
      });
    return () => controller.abort();
  }, []);

  const activePlugin: WorkbenchTabPlugin = resolveWorkbenchPlugin(activeTabId);
  const ActiveView = activePlugin.component;

  const handleSelectTab = (plugin: WorkbenchTabPlugin) => {
    setActiveTabId(plugin.id);
    if (typeof window !== "undefined") {
      const targetPath = `/${plugin.id}`;
      if (window.location.pathname !== targetPath) {
        window.history.pushState(null, "", targetPath);
      }
    }
  };

  const apiHealthy = health !== null && health.status === "ok" && !healthError;

  return (
    <div className="flex min-h-dvh flex-col bg-[#f4f6fa] text-slate-900 lg:flex-row">
      <aside className="flex shrink-0 flex-col border-b border-obsidian-800 bg-obsidian-950 text-slate-100 lg:w-72 lg:border-b-0 lg:border-r">
        <div className="flex items-center gap-3 border-b border-obsidian-800/90 px-5 py-5">
          <BrandMark />
          <div className="min-w-0">
            <div className="flex items-center gap-2">
              <h1 className="truncate text-sm font-semibold tracking-tight text-white">
                CFO Workbench
              </h1>
              <span className="rounded border border-sky-400/30 bg-sky-400/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-sky-300">
                IRI v2
              </span>
            </div>
            <p className="mt-0.5 truncate text-[11px] text-slate-400">
              Cross-Facility Orchestrator
            </p>
          </div>
        </div>

        <nav
          aria-label="Workbench navigation"
          className="flex gap-1.5 overflow-x-auto px-3 py-3 lg:flex-1 lg:flex-col lg:overflow-visible lg:py-4"
        >
          <p className="hidden px-2.5 pb-1.5 text-[10px] font-semibold uppercase tracking-[0.12em] text-slate-400 lg:block">
            Operations Modules
          </p>
          {workbenchPlugins.map((plugin) => {
            const isActive = plugin.id === activePlugin.id;
            return (
              <button
                key={plugin.id}
                type="button"
                onClick={() => handleSelectTab(plugin)}
                aria-current={isActive ? "page" : undefined}
                className={`group flex shrink-0 items-start justify-between gap-2 rounded-lg border px-3 py-2.5 text-left transition-colors lg:w-full ${
                  isActive
                    ? "border-sky-400/30 bg-obsidian-800/90 text-white shadow-sm"
                    : "border-transparent text-slate-300 hover:bg-obsidian-900 hover:text-white"
                }`}
              >
                <div className="min-w-0">
                  <span className="block text-sm font-medium leading-tight">
                    {plugin.label}
                  </span>
                  <span className="mt-0.5 hidden truncate text-[11px] text-slate-400 lg:block">
                    {plugin.subtitle}
                  </span>
                </div>
                {plugin.badge ? (
                  <span
                    className={`shrink-0 rounded px-1.5 py-0.5 font-mono text-[10px] font-semibold ${
                      isActive
                        ? "bg-sky-400/20 text-sky-200"
                        : "bg-obsidian-900 text-slate-400"
                    }`}
                  >
                    {plugin.badge}
                  </span>
                ) : null}
              </button>
            );
          })}
        </nav>

        <div className="hidden border-t border-obsidian-800/90 p-4 lg:block">
          <div className="rounded-lg border border-obsidian-800 bg-obsidian-900/90 p-3.5 text-xs">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[10px] font-semibold uppercase tracking-[0.1em] text-slate-400">
                Control Plane
              </span>
              <span className="inline-flex items-center gap-1.5 font-mono text-[11px] text-slate-200">
                <span
                  className={`h-2 w-2 rounded-full ${
                    apiHealthy
                      ? "bg-emerald-400"
                      : healthError
                        ? "bg-rose-400"
                        : "bg-slate-500"
                  }`}
                  aria-hidden="true"
                />
                {health ? health.status : healthError ? "offline" : "checking"}
              </span>
            </div>

            <dl className="mt-3 space-y-1.5 text-[11px]">
              <div className="flex items-center justify-between gap-2">
                <dt className="text-slate-400">Catalog</dt>
                <dd className="font-mono text-slate-200">
                  {health ? health.backend : "—"}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-2">
                <dt className="text-slate-400">Registered sites</dt>
                <dd className="cfo-tabular font-mono text-slate-200">
                  {health ? health.site_count : "—"}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-2">
                <dt className="text-slate-400">Deployment</dt>
                <dd className="font-mono text-sky-300">NERSC Spin</dd>
              </div>
            </dl>
          </div>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-10 border-b border-slate-200/90 bg-white/90 px-6 py-3.5 backdrop-blur-sm">
          <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-3">
            <div className="flex min-w-0 items-center gap-2.5">
              <span className="text-sm font-semibold text-obsidian-950">
                {activePlugin.label}
              </span>
              <span className="text-slate-300" aria-hidden="true">
                /
              </span>
              <span className="truncate text-xs text-slate-500">
                {activePlugin.subtitle}
              </span>
            </div>

            <div className="flex flex-wrap items-center gap-2 text-[11px]">
              <span className="inline-flex items-center gap-1.5 rounded-full border border-slate-200 bg-slate-50 px-2.5 py-1 font-mono text-slate-600">
                <span
                  className={`h-1.5 w-1.5 rounded-full ${
                    apiHealthy
                      ? "bg-emerald-500"
                      : healthError
                        ? "bg-rose-500"
                        : "bg-slate-400"
                  }`}
                  aria-hidden="true"
                />
                <span>
                  API: {health ? `${health.status} (${health.backend})` : healthError ? "unreachable" : "connecting"}
                </span>
              </span>
              <span className="hidden rounded-full border border-iri-200 bg-iri-50 px-2.5 py-1 font-medium text-iri-700 sm:inline-flex">
                DOE IRI Facility API v2
              </span>
            </div>
          </div>
        </header>

        <main className="cfo-grid-backdrop flex-1 px-6 py-7">
          <div className="mx-auto max-w-7xl">
            <ActiveView />
          </div>
        </main>
      </div>
    </div>
  );
}

export default App;
