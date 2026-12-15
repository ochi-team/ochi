import { For } from "solid-js";
import ToggleButton from "@/components/ui/ToggleButton";

interface QueryTimePresetsProps {
  range: string;
  setRange: (value: string) => void;
  queryHasRangeToReplace: boolean;
}

const presets = ["5m", "15m", "1h", "6h", "24h"];
presets.forEach((it) => {
  if (it.startsWith("-")) throw Error("presets values are invalid, none of them must be negative");
});

export default function QueryTimePresets(props: QueryTimePresetsProps) {
  return (
    <>
      <span class="pr-ds-4">Time</span>
      <For each={presets}>
        {(preset) => (
          <ToggleButton
            disabled={!props.queryHasRangeToReplace}
            pressed={props.range === `-${preset}`}
            onChange={() => props.setRange(`-${preset}`)}
          >
            {preset}
          </ToggleButton>
        )}
      </For>
    </>
  );
}
