import { formatNumber } from "@/lib/number";

interface SegmentedProps<T extends string> {
  /** The group's accessible name. */
  label: string;
  value: T;
  options: { value: T; label: string; count?: number }[];
  onChange: (value: T) => void;
}

/** A choice between filters for the list below it. There are no tab panels
 * to switch, so these are toggle buttons rather than tabs. */
export function Segmented<T extends string>({ label, value, options, onChange }: SegmentedProps<T>) {
  return (
    <div role="group" aria-label={label} className="inline-flex rounded-md border bg-bg p-0.5 text-xs">
      {options.map((option) => (
        <button
          key={option.value}
          type="button"
          aria-pressed={value === option.value}
          onClick={() => onChange(option.value)}
          className={`rounded px-2.5 py-1 transition ${
            value === option.value ? "bg-primary-subtle text-primary-subtle-fg" : "text-muted-fg hover:text-fg"
          }`}
        >
          {option.label}
          {option.count !== undefined && <span className="ml-0.5 tabular-nums"> {formatNumber(option.count)}</span>}
        </button>
      ))}
    </div>
  );
}
