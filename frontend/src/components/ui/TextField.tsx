import { Label } from "radix-ui";
import { type ComponentProps, useId } from "react";

type TextFieldProps = Omit<ComponentProps<"input">, "className" | "id"> & { label: string };

/** A labelled line to write on, like a field of a printed form. */
export function TextField({ label, ...props }: TextFieldProps) {
  const id = useId();
  return (
    <div>
      <Label.Root htmlFor={id} className="text-note font-semibold text-ink-faded">
        {label}
      </Label.Root>
      <input
        id={id}
        className="block w-full border-b border-ink bg-paper py-snug font-mono text-lead"
        {...props}
      />
    </div>
  );
}
