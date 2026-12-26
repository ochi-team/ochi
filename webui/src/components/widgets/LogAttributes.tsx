import { createMemo, createSignal, For, onCleanup, Show } from "solid-js";
import { useHotkey, useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys, KeymapKey } from "@/modules/keymap";
import { matchingAttributeFilters } from "@/modules/query";
import { parseQuerySyntax } from "@/modules/querySyntax";
import type { JsonValue, LogEntry } from "@/client/query";
import Button from "@/components/ui/Button";
import Separator from "@/components/ui/Separator";
import Keycap from "@/components/ui/Keycap";

export type AttributeFilterHandler = (key: string, value: JsonValue, exclude: boolean) => void;

export default function LogAttributes(props: {
  entry: LogEntry;
  query?: string;
  onFilter?: AttributeFilterHandler;
  selectedKey: string | null;
  onSelect: (key: string | null) => void;
}) {
  const [copiedKey, setCopiedKey] = createSignal<string | null>(null);
  const syntax = createMemo(() => parseQuerySyntax(props.query ?? ""));
  let timeout: ReturnType<typeof setTimeout>;
  onCleanup(() => {
    clearTimeout(timeout);
    if (props.selectedKey !== null) props.onSelect(null);
  });

  async function copy(key: string, value: JsonValue) {
    clearTimeout(timeout);
    try {
      await navigator.clipboard.writeText(attributeValue(value));
      setCopiedKey(key);
    } catch (err) {
      console.error("failed to copy attribute:", err);
    }
    timeout = setTimeout(() => setCopiedKey(null), 1200);
  }

  useHotkey(
    appHotkeys.copy,
    () => {
      const key = props.selectedKey;
      if (key === null) return;

      if (!Object.hasOwn(props.entry, key)) {
        console.error(`attribute entry doesn't contain key=${key}, failed to copy`, key);
        return;
      }

      void copy(key, props.entry[key]!);
    },
    // each expanded log registers copy
    { conflictBehavior: "allow" },
  );

  function filterSelected(exclude: boolean) {
    const key = props.selectedKey;
    if (key === null) return;

    if (!Object.hasOwn(props.entry, key)) {
      console.error(`attribute entry doesn't contain key=${key}, failed to filter`, key);
      return;
    }

    props.onFilter?.(key, props.entry[key]!, exclude);
  }

  useHotkey(appHotkeys.attributeInclude, () => filterSelected(false), {
    conflictBehavior: "allow",
  });
  useHotkey(appHotkeys.attributeExclude, () => filterSelected(true), { conflictBehavior: "allow" });

  return (
    <dl
      aria-label="Log attributes"
      // clean on leaving the list
      onPointerLeave={() => props.onSelect(null)}
      onFocusOut={(event) => {
        // if the list (currentTarget) contains relatedTarget, then it still moves inside the list,
        // delegate the event handling to the item's onFocusIn
        if (!event.currentTarget.contains(event.relatedTarget as Node | null)) {
          props.onSelect(null);
        }
      }}
      class="min-w-[360px] font-mono text-12 leading-16"
    >
      <For each={Object.entries(props.entry)}>
        {([key, value]) => {
          const included = createMemo(
            () => matchingAttributeFilters(syntax(), key, value, false).length > 0,
          );
          const excluded = createMemo(
            () => matchingAttributeFilters(syntax(), key, value, true).length > 0,
          );
          return (
            <div
              data-selected={String(props.selectedKey === key)}
              // change the key on entering the attribute
              onPointerEnter={() => props.onSelect(key)}
              onFocusIn={() => props.onSelect(key)}
              class="flex min-h-[30px] items-center gap-ds-12 border-b border-l-2 border-b-gray-2 border-l-transparent py-ds-3 pl-ds-3 last:border-b-0 data-[selected=true]:border-l-gray-11 data-[selected=true]:bg-gray-2"
            >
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
                  hotkey={appHotkeys.attributeInclude}
                  symbol="+"
                  selected={props.selectedKey === key}
                  active={included()}
                  activeClass="aria-pressed:bg-attribute-include-bg! aria-pressed:text-attribute-include-text! aria-pressed:shadow-[inset_0_0_0_1px_var(--color-attribute-include-text)]"
                  onClick={() => props.onFilter?.(key, value, false)}
                />
                <AttributeAction
                  label={`Exclude ${key}`}
                  hotkey={appHotkeys.attributeExclude}
                  symbol="−"
                  selected={props.selectedKey === key}
                  active={excluded()}
                  activeClass="aria-pressed:bg-attribute-exclude-bg! aria-pressed:text-attribute-exclude-text! aria-pressed:shadow-[inset_0_0_0_1px_var(--color-attribute-exclude-text)]"
                  onClick={() => props.onFilter?.(key, value, true)}
                />
                <Separator />
                <AttributeActionIcon
                  label={`Copy ${key} value`}
                  copied={copiedKey() === key}
                  selected={props.selectedKey === key}
                  onClick={() => copy(key, value)}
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
  copied: boolean;
  selected: boolean;
  onClick: () => Promise<void>;
}

function AttributeActionIcon(props: AttributeActionIconProps) {
  const copyLabel = useHotkeyLabel(appHotkeys.copy);

  return (
    <Button
      variant="icon"
      aria-label={props.label}
      title={`Copy value (${copyLabel()})`}
      onClick={props.onClick}
      class={[
        "h-6 gap-ds-6 rounded-4 hover:text-gray-12",
        { "w-7": !props.selected, "min-w-[54px] px-ds-4": props.selected },
        { "motion-safe:animate-[copy-feedback_200ms_ease-out]": props.copied },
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
        <use href={`/icons.svg#${props.copied ? "check" : "copy"}`} />
      </svg>
      <AttributeHotkey label={copyLabel()} selected={props.selected} />
    </Button>
  );
}

function attributeValue(value: JsonValue) {
  if (typeof value === "string") return value;
  return JSON.stringify(value);
}

function AttributeAction(props: {
  label: string;
  hotkey: KeymapKey;
  symbol: string;
  // the attribute is selected
  selected: boolean;
  // the action is active
  active: boolean;
  activeClass: string;
  onClick: () => void;
}) {
  const hotkeyLabel = useHotkeyLabel(props.hotkey);

  return (
    <Button
      variant="icon"
      aria-label={props.label}
      title={`${props.label} (${hotkeyLabel()})`}
      aria-pressed={String(props.active) as "true" | "false"}
      onClick={props.onClick}
      class={[
        "h-6 gap-ds-6 rounded-4 font-sans text-16 leading-20 hover:text-gray-12",
        { "w-7": !props.selected, "min-w-[54px] px-ds-4": props.selected },
        props.activeClass,
      ]}
    >
      {props.symbol}
      <AttributeHotkey label={hotkeyLabel()} selected={props.selected} />
    </Button>
  );
}

function AttributeHotkey(props: { label: string; selected: boolean }) {
  return (
    <Show when={props.selected}>
      <span aria-hidden="true">
        <Keycap label={props.label} />
      </span>
    </Show>
  );
}
