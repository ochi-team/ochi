import { ToggleButton as KToggleButton } from "@kobalte/core/toggle-button";
import type { ComponentProps } from "@solidjs/web";

export default function ToggleButton(props: ComponentProps<typeof KToggleButton<"button">>) {
  return (
    <KToggleButton
      {...props}
      class={[
        "h-7 rounded-6 border border-gray-6 px-ds-10 text-16 enabled:hover:bg-gray-3 data-pressed:border-dark-ring data-pressed:bg-dark-accent data-pressed:text-dark-accent-foreground",
        props.class,
      ]}
    />
  );
}
