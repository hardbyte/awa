/** What the maintenance prune control says, in words. */
import type { RuntimeControls } from "@/lib/api";
import { plural } from "@/lib/number";

export interface PruneSummary {
  label: string;
  /** What the label leaves out, e.g. how many workers haven't confirmed. */
  note?: string;
  tone: "neutral" | "warning";
  /** Whether an operator has asked pruning to stop. */
  halted: boolean;
}

/** Null while loading and for a server without the endpoint. */
export function pruneSummary(controls: RuntimeControls | null | undefined): PruneSummary | null {
  if (!controls) return null;
  const { prune, unavailable } = controls;
  if (!prune) {
    switch (unavailable) {
      case "row_missing":
        return { label: "Off", note: "its control row is missing", tone: "warning", halted: false };
      case "not_permitted":
        return { label: "Unknown", note: "this server's role can't read it", tone: "neutral", halted: false };
      default:
        return { label: "Unknown", note: "the schema predates the control", tone: "neutral", halted: false };
    }
  }
  const unobserving = prune.unobserving_runtimes.length;
  const unconfirmed = unobserving > 0 ? `${plural(unobserving, "worker")} can't confirm it` : undefined;
  if (prune.requested.halt_id === null) {
    return { label: "Running", note: unconfirmed, tone: "neutral", halted: false };
  }
  switch (prune.state) {
    case "halted":
      return { label: "Halted", note: "confirmed by every live worker", tone: "warning", halted: true };
    case "pending":
    case "draining":
      return { label: "Halting", note: "waiting for work in progress", tone: "warning", halted: true };
    default:
      return {
        label: "Halt unconfirmed",
        note: unconfirmed ?? (prune.runtimes.some((r) => r.live) ? "work may still be settling" : "no live workers"),
        tone: "warning",
        halted: true,
      };
  }
}
