import type { ReactNode, Ref } from "react";

interface PageHeadingProps {
  title: string;
  /** What the page holds at the moment. */
  note: ReactNode;
  children: ReactNode;
  ref?: Ref<HTMLHeadingElement>;
}

/** Title of a page and of the browser tab, with its controls on the right. */
export function PageHeading({ title, note, children, ref }: PageHeadingProps) {
  return (
    <div className="mb-group flex flex-wrap items-end justify-between gap-group">
      <title>{`${title} · FraudStream`}</title>
      <div>
        <h1 ref={ref} tabIndex={-1} className="font-serif text-title font-medium">
          {title}
        </h1>
        <p className="text-ink-faded">{note}</p>
      </div>
      <div className="flex gap-snug">{children}</div>
    </div>
  );
}
