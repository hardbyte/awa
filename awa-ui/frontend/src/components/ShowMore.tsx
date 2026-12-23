import { useState } from "react";
import { LIST_STEP } from "@/lib/constants";
import { formatNumber } from "@/lib/number";

/**
 * Shows a long list a step at a time, so a page with hundreds of rows stays
 * quick to render and refresh. A new `resetKey` starts again at one step.
 */
export function useSteppedList<T>(items: T[], resetKey = "") {
  const [state, setState] = useState({ key: resetKey, limit: LIST_STEP });
  const limit = state.key === resetKey ? state.limit : LIST_STEP;
  return {
    shown: items.slice(0, limit),
    total: items.length,
    showMore: () => setState({ key: resetKey, limit: limit + LIST_STEP }),
  };
}

export function ShowMore({ list, noun }: { list: { shown: unknown[]; total: number; showMore: () => void }; noun: string }) {
  const hidden = list.total - list.shown.length;
  if (hidden <= 0) return null;
  return (
    <p className="mt-3 flex items-center gap-3 text-sm text-muted-fg" data-testid="show-more">
      <span>
        Showing {formatNumber(list.shown.length)} of {formatNumber(list.total)} {noun}
      </span>
      <button type="button" onClick={list.showMore} className="text-link hover:underline">
        Show {formatNumber(Math.min(hidden, LIST_STEP))} more
      </button>
    </p>
  );
}
