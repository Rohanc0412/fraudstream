import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";

const cellStyle = cva("border-rule px-cell py-tight not-first:border-l first:pl-0 last:pr-0", {
  variants: {
    kind: {
      text: "text-left",
      figure: "text-right font-mono whitespace-nowrap tabular-nums",
      code: "text-left font-mono whitespace-nowrap tabular-nums",
      note: "min-w-note text-left font-mono text-note",
    },
  },
  defaultVariants: { kind: "text" },
});

type CellKind = VariantProps<typeof cellStyle>;

/** A ruled table. It scrolls sideways by itself, so the page never does. */
export function Table({
  label,
  ...props
}: Omit<ComponentProps<"table">, "className"> & { label: string }) {
  return (
    // Without a tab stop, a keyboard could not scroll it.
    // eslint-disable-next-line jsx-a11y/no-noninteractive-tabindex
    <div role="region" aria-label={label} tabIndex={0} className="overflow-x-auto">
      <table className="w-full border-collapse rule-double-b" {...props} />
    </div>
  );
}

type HeadCellProps = Omit<ComponentProps<"th">, "className"> & { isFigure?: boolean };

export function HeadCell({ isFigure = false, ...props }: HeadCellProps) {
  return (
    <th
      scope="col"
      className={`border-y border-y-ink px-cell py-tight text-note not-first:border-l not-first:border-l-rule font-semibold whitespace-nowrap text-ink-faded first:pl-0 last:pr-0 ${isFigure ? "text-right" : "text-left"}`}
      {...props}
    />
  );
}

export function Cell({ kind, ...props }: Omit<ComponentProps<"td">, "className"> & CellKind) {
  return <td className={cellStyle({ kind })} {...props} />;
}
