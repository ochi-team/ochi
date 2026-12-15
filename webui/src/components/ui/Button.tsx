import { Button as KButton } from "@kobalte/core/button";
import type { ComponentProps } from "@solidjs/web";
import { omit } from "solid-js";

type ButtonProps = ComponentProps<typeof KButton<"button">> & {
  variant?: "primary" | "icon" | "help" | "text";
};

const variants = {
  primary:
    "group h-9 gap-ds-8 rounded-6 border border-gray-6 bg-dark-primary text-dark-primary-foreground enabled:border-dark-primary enabled:hover:brightness-110 data-disabled:bg-gray-3 data-disabled:text-gray-11 data-disabled:opacity-45",
  icon: "size-6 rounded-3 text-[18px] leading-22 hover:bg-gray-3",
  help: "size-8 rounded-99 border border-gray-6 bg-gray-2 text-16 leading-20 font-semibold text-gray-11 hover:border-dark-ring hover:bg-dark-accent hover:text-dark-accent-foreground aria-expanded:border-dark-ring aria-expanded:bg-dark-accent aria-expanded:text-dark-accent-foreground",
  text: "min-h-6 rounded-2 font-mono text-12 text-gray-11 hover:text-gray-12",
};

export default function Button(props: ButtonProps) {
  const buttonProps = omit(props, "variant", "class");
  return (
    <KButton
      {...buttonProps}
      class={[
        "inline-flex shrink-0 items-center justify-center",
        variants[props.variant ?? "text"],
        props.class,
      ]}
    />
  );
}
