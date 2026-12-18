import type { JobState } from "../../api/types";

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

export function truncateToken(value: string, prefixLength = 12): string {
  if (value.length <= prefixLength + 1) {
    return value;
  }
  return `${value.slice(0, prefixLength)}…`;
}

export function JobStateBadge({ state }: { state: JobState }) {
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
