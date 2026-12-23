import { formatCount } from "@/lib/number";

/** Available count; prefixed with "≈" when the backlog exceeds the exact-count limit. */
export function AvailableCount({ count, isEstimate }: { count: number; isEstimate?: boolean }) {
  if (!isEstimate) return <>{formatCount(count)}</>;
  return (
    <span title="Estimated: the backlog exceeds the exact-count limit. The oldest wait is a lower bound.">
      {formatCount(count, true)}
    </span>
  );
}
