import { For } from "solid-js";
import type { JsonValue, LogEntry } from "@/client/query";
import Button from "@/components/ui/Button";
import Separator from "@/components/ui/Separator";

export default function LogAttributes(props: { entry: LogEntry }) {
  return (
    <dl aria-label="Log attributes" class="min-w-[360px] font-mono text-12 leading-16">
      <For each={Object.entries(props.entry)}>
        {([key, value]) => (
          <div class="flex min-h-[30px] items-center gap-ds-12 border-b border-gray-2 py-ds-3 last:border-b-0">
            <dt class="w-[120px] shrink-0 wrap-anywhere text-gray-12 sm:w-[180px]">{key}</dt>
            <dd class="min-w-0 flex-1 wrap-anywhere whitespace-pre-wrap text-gray-12">
              {attributeValue(value)}
            </dd>
            <div class="flex shrink-0 items-center gap-ds-2 text-gray-11">
              <AttributeAction label={`Include ${key}`} symbol="+" />
              <AttributeAction label={`Exclude ${key}`} symbol="−" />
              <Separator />
              <AttributeActionIcon
                label={`Copy ${key} value`}
                title="Copy value"
                icon="copy"
                onClick={() => navigator.clipboard.writeText(attributeValue(value))}
              />
            </div>
          </div>
        )}
      </For>
    </dl>
  );
}

interface AttributeActionIconProps {
  label: string;
  title: string;
  icon: string;
  onClick: () => Promise<void>;
}

function AttributeActionIcon(props: AttributeActionIconProps) {
  return (
    <Button
      variant="icon"
      aria-label={props.label}
      title={props.title}
      onClick={props.onClick}
      class="h-6 w-7 rounded-4 hover:text-gray-12"
    >
      <svg
        aria-hidden="true"
        width="13"
        height="13"
        viewBox="0 0 16 16"
        fill="none"
        stroke="currentColor"
      >
        <use href={`/icons.svg#${props.icon}`} />
      </svg>
    </Button>
  );
}

function attributeValue(value: JsonValue) {
  if (typeof value === "string") return value;
  return JSON.stringify(value);
}

function AttributeAction(props: { label: string; symbol: string }) {
  return (
    <Button
      variant="icon"
      aria-label={props.label}
      title={props.label}
      class="h-6 w-7 rounded-4 font-sans text-16 leading-20 hover:text-gray-12"
    >
      {props.symbol}
    </Button>
  );
}
