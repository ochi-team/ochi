import { createMemo, createSignal, For, onCleanup } from "solid-js";
import { useHotkey, useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { matchingAttributeFilters } from "@/modules/query";
import { parseQuerySyntax } from "@/modules/querySyntax";
import type { JsonValue, LogEntry } from "@/client/query";
import Button from "@/components/ui/Button";
import Separator from "@/components/ui/Separator";

export type AttributeFilterHandler = (key: string, value: JsonValue, exclude: boolean) => void;

export default function LogAttributes(props: {
  entry: LogEntry;
  query?: string;
  onFilter?: AttributeFilterHandler;
}) {
  const syntax = createMemo(() => parseQuerySyntax(props.query ?? ""));
  return (
    <dl aria-label="Log attributes" class="min-w-[360px] font-mono text-12 leading-16">
      <For each={Object.entries(props.entry)}>
        {([key, value]) => {
          const included = createMemo(
            () => matchingAttributeFilters(syntax(), key, value, false).length > 0,
          );
          const excluded = createMemo(
            () => matchingAttributeFilters(syntax(), key, value, true).length > 0,
          );
          return (
            <div class="flex min-h-[30px] items-center gap-ds-12 border-b border-gray-2 py-ds-3 last:border-b-0">
              <dt class="w-[120px] shrink-0 wrap-anywhere text-gray-12 sm:w-[180px]">{key}</dt>
              <dd class="min-w-0 flex-1 wrap-anywhere whitespace-pre-wrap text-gray-12">
                <span
                  class={{
                    "text-attribute-include-text": included(),
                    "text-attribute-exclude-text": excluded(),
                  }}
                >
                  {attributeValue(value)}
                </span>
              </dd>
              <div class="flex shrink-0 items-center gap-ds-2 text-gray-11">
                <AttributeAction
                  label={`Include ${key}`}
                  symbol="+"
                  active={included()}
                  activeClass="aria-pressed:bg-attribute-include-bg! aria-pressed:text-attribute-include-text! aria-pressed:shadow-[inset_0_0_0_1px_var(--color-attribute-include-text)]"
                  onClick={() => props.onFilter?.(key, value, false)}
                />
                <AttributeAction
                  label={`Exclude ${key}`}
                  symbol="−"
                  active={excluded()}
                  activeClass="aria-pressed:bg-attribute-exclude-bg! aria-pressed:text-attribute-exclude-text! aria-pressed:shadow-[inset_0_0_0_1px_var(--color-attribute-exclude-text)]"
                  onClick={() => props.onFilter?.(key, value, true)}
                />
                <Separator />
                <AttributeActionIcon
                  label={`Copy ${key} value`}
                  onClick={() => navigator.clipboard.writeText(attributeValue(value))}
                />
              </div>
            </div>
          );
        }}
      </For>
    </dl>
  );
}

interface AttributeActionIconProps {
  label: string;
  onClick: () => Promise<void>;
}

function AttributeActionIcon(props: AttributeActionIconProps) {
  let button!: HTMLButtonElement;
  const [copied, setCopied] = createSignal(false);
  let timeout: ReturnType<typeof setTimeout>;
  onCleanup(() => clearTimeout(timeout));

  useHotkey(appHotkeys.copy, copy, {
    get target() {
      return button.parentElement!.parentElement!;
    },
  });
  async function copy() {
    clearTimeout(timeout);
    try {
      await props.onClick();
      setCopied(true);
    } catch (err) {
      console.error("failed to copy attribute:", err);
    }
    timeout = setTimeout(() => setCopied(false), 1200);
  }

  const copyLabel = useHotkeyLabel(appHotkeys.copy);

  return (
    <Button
      ref={button}
      variant="icon"
      aria-label={props.label}
      title={`Copy value (${copyLabel()})`}
      onClick={copy}
      class={[
        "h-6 w-7 rounded-4 hover:text-gray-12",
        { "motion-safe:animate-[copy-feedback_200ms_ease-out]": copied() },
      ]}
    >
      <svg
        aria-hidden="true"
        width="13"
        height="13"
        viewBox="0 0 16 16"
        fill="none"
        stroke="currentColor"
      >
        <use href={`/icons.svg#${copied() ? "check" : "copy"}`} />
      </svg>
    </Button>
  );
}

function attributeValue(value: JsonValue) {
  if (typeof value === "string") return value;
  return JSON.stringify(value);
}

function AttributeAction(props: {
  label: string;
  symbol: string;
  active: boolean;
  activeClass: string;
  onClick: () => void;
}) {
  return (
    <Button
      variant="icon"
      aria-label={props.label}
      title={props.label}
      aria-pressed={String(props.active) as "true" | "false"}
      onClick={props.onClick}
      class={[
        "h-6 w-7 rounded-4 font-sans text-16 leading-20 hover:text-gray-12",
        props.activeClass,
      ]}
    >
      {props.symbol}
    </Button>
  );
}
