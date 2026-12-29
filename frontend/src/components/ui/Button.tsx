import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";

const buttonStyle = cva(
  "cursor-pointer border border-ink font-semibold whitespace-nowrap disabled:cursor-default disabled:opacity-60",
  {
    variants: {
      variant: {
        solid: "bg-ink text-paper hover:bg-ink-faded",
        outline: "bg-paper text-ink hover:bg-ink hover:text-paper",
      },
      size: {
        small: "px-snug py-hair text-note",
        large: "w-full px-group py-snug text-lead",
      },
    },
  },
);

type ButtonProps = Omit<ComponentProps<"button">, "className"> &
  Required<VariantProps<typeof buttonStyle>>;

export function Button({ variant, size, type = "button", ...props }: ButtonProps) {
  return <button type={type} className={buttonStyle({ variant, size })} {...props} />;
}
