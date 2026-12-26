import { createMemo, createSignal, For, Show } from "solid-js";
import type { JSX } from "@solidjs/web";
import { Alert } from "@kobalte/core/alert";
import type { JsonValue, LogEntry } from "@/client/query";
import LogsSkeleton from "./LogsSkeleton";
import LogAttributes, { type AttributeFilterHandler } from "./LogAttributes";
import { createNavigatable } from "@/modules/navigation";
import { useHotkey } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

const SEVERITY_KEYS = ["level", "lvl", "@level", "severity"];

const DISPLAY_FULL_LINE = true;

interface LogsProps {
  lines: LogEntry[];
  pending: boolean;
  error: string;
  elapsedMs?: number;
  empty?: JSX.Element;
  query?: string;
  onFilter?: AttributeFilterHandler;
}

const dateFormat = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  year: "numeric",
  timeZone: "UTC",
});

export default function Logs(props: LogsProps) {
  return (
    <Show when={!props.pending} fallback={<LogsSkeleton />}>
      <section aria-label="Logs" class="flex min-h-0 min-w-0 flex-1 flex-col">
        <Show when={props.error}>
          <Alert as="p" class="border-b border-gray-6 px-ds-16 py-ds-12 text-status-error-text">
            {props.error}
          </Alert>
        </Show>

        <header class="flex h-12 shrink-0 items-center border-b border-gray-6 bg-gray-2 px-ds-16 font-system text-12 leading-16">
          <div role="status" class="flex flex-wrap items-center gap-x-ds-12">
            <span class="font-semibold text-gray-12">Results</span>{" "}
            <span class="text-text-secondary">
              {props.lines.length.toLocaleString("en-US")} logs
            </span>
            <Show when={props.elapsedMs !== undefined}>
              {" "}
              <span class="text-status-info-text">Completed</span>{" "}
              <span class="text-text-disabled">{props.elapsedMs} ms</span>
            </Show>
          </div>
        </header>
        <LogResults
          lines={props.lines}
          empty={props.empty}
          query={props.query}
          onFilter={props.onFilter}
        />
      </section>
    </Show>
  );
}

interface LogResultsProps {
  lines: LogEntry[];
  empty?: JSX.Element;
  query?: string;
  onFilter?: AttributeFilterHandler;
}
function LogResults(props: LogResultsProps) {
  const groups = createMemo(() => groupLogs(props.lines));
  // the entire logs screen shares the selected attribute,
  // so the performed actions could have been applied to a single attribute on the screen
  const [selectedAttribute, setSelectedAttribute] = createSignal<SelectedAttribute | null>(null);
  const { point, select, active } = createNavigatable(
    () => groups().flatMap((group) => group.lines),
    {
      scrollMarginTop: (line) => line.header!.getBoundingClientRect().height,
    },
  );

  useHotkey(appHotkeys.attributesOpen, () => {
    active()?.element?.click();
  });

  return (
    <div
      class="min-h-0 flex-1 overflow-auto"
      tabindex={0}
      onPointerMove={point}
      onPointerLeave={() => select(null)}
    >
      <Show when={props.lines.length} fallback={props.empty ?? <p class="p-ds-16">No logs</p>}>
        <table
          aria-label="Log entries"
          class="w-full border-separate border-spacing-0 text-left font-mono leading-20"
        >
          <thead class="sr-only">
            <tr>
              <th>Time (UTC)</th>
              <th>Severity</th>
              <th>Message</th>
            </tr>
          </thead>
          <For each={groups()}>
            {(group) => (
              <tbody>
                <tr>
                  <th
                    ref={(header) => {
                      for (const line of group.lines) line.header = header;
                    }}
                    colspan={3}
                    scope="rowgroup"
                    class="sticky top-0 border-y border-gray-6 bg-gray-2 px-ds-12 py-ds-8 font-sans text-12 font-medium text-gray-11"
                  >
                    {group.date}
                  </th>
                </tr>
                <For each={group.lines}>
                  {(line) => (
                    <LogLine
                      line={line}
                      query={props.query}
                      onFilter={props.onFilter}
                      selectedAttribute={selectedAttribute()}
                      onSelectAttribute={setSelectedAttribute}
                    />
                  )}
                </For>
              </tbody>
            )}
          </For>
        </table>
      </Show>
    </div>
  );
}

type Group = {
  date: string;
  lines: GrouppedLine[];
};

type GrouppedLine = Line & {
  index: number;
  entry: LogEntry;
  element: HTMLTableRowElement | null;
  header: HTMLElement | null;
};

function groupLogs(lines: LogEntry[]) {
  const groups: Group[] = [];
  for (const [index, entry] of lines.entries()) {
    const line = logRow(entry);
    let group = groups.at(-1);
    if (!group || group.date !== line.date) {
      group = { date: line.date, lines: [] };
      groups.push(group);
    }
    group.lines.push({ ...line, index, entry, element: null, header: null });
  }
  return groups;
}

type Line = {
  date: string;
  timestamp: string;
  time: string;
  level: string;
  message: string;
};

function logRow(entry: LogEntry): Line {
  const timestamp = textValue(entry._time);
  const date = new Date(timestamp);
  let day = "";
  let time = timestamp;
  if (!Number.isNaN(date.getTime())) {
    day = dateFormat.format(date);
    time = date.toISOString().slice(11, 23);
  }

  const severityKey = SEVERITY_KEYS.find((key) => !!entry[key]);
  const level = severityKey ? textValue(entry[severityKey]).toUpperCase() : "";

  let payload: string[] = [];
  if (DISPLAY_FULL_LINE) {
    if (Object.hasOwn(entry, "_msg")) payload.push(`_msg=${textValue(entry["_msg"])}`);
    payload = displayFullLine(payload, entry, severityKey);
  } else {
    payload = displayMsg(entry, severityKey);
  }

  return { date: day, timestamp, time, level, message: payload.join(" ") };
}

function displayMsg(entry: LogEntry, severityKey: string | undefined) {
  const payload: string[] = [];

  if (entry._msg != null) {
    payload.push(textValue(entry._msg));
  } else {
    for (const [key, value] of Object.entries(entry)) {
      if (key === "_time" || key === "_msg" || key === severityKey) continue;
      payload.push(`${key}=${textValue(value)}`);
    }
  }

  return payload;
}
function displayFullLine(payload: string[], entry: LogEntry, severityKey: string | undefined) {
  for (const [key, value] of Object.entries(entry)) {
    if (key === "_time" || key === "_msg" || key === severityKey) continue;
    payload.push(`${key}=${textValue(value)}`);
  }

  return payload;
}

function textValue(value: JsonValue | undefined): string {
  if (value === undefined) return "";
  if (typeof value === "string") return value;
  return JSON.stringify(value);
}

function severityClass(severity: string): string {
  switch (severity) {
    case "ERROR":
    case "FATAL":
    case "CRITICAL":
      return "text-status-error-text";
    case "WARN":
    case "WARNING":
      return "text-status-warning-text";
    case "INFO":
      return "text-dark-ring";
    default:
      return "text-gray-11";
  }
}

type SelectedAttribute = {
  key: string;
  line: GrouppedLine;
};

interface LogLineProps {
  line: GrouppedLine;
  query?: string;
  onFilter?: AttributeFilterHandler;
  selectedAttribute: SelectedAttribute | null;
  onSelectAttribute: (selection: SelectedAttribute | null) => void;
}

function LogLine(props: LogLineProps) {
  const [expanded, setExpanded] = createSignal(false);
  const dataExpaned = () => (expanded() ? "true" : "false");

  const selectedKey = createMemo(() => {
    if (props.selectedAttribute?.line === props.line) return props.selectedAttribute.key;
    return null;
  });
  function selectAttribute(key: string | null) {
    if (key !== null) {
      props.onSelectAttribute({ line: props.line, key });
    } else {
      props.onSelectAttribute(null);
    }
  }

  return (
    <>
      <tr
        onClick={() => setExpanded((value) => !value)}
        data-expanded={dataExpaned()}
        ref={(row) => {
          props.line.element = row;
        }}
        data-navigation-index={props.line.index}
        class="cursor-pointer aria-selected:bg-gray-2 data-[expanded=true]:bg-gray-2 [&[data-expanded=false]>td]:border-b [&[data-expanded=false]>td]:border-b-gray-3 [&[data-expanded=true]>td:first-child]:border-log-selection-border"
      >
        <td class="w-[116px] border-l-2 border-transparent py-ds-5 pr-ds-8 pl-ds-12 align-top text-12 whitespace-nowrap text-gray-11">
          <time datetime={props.line.timestamp} title={props.line.timestamp}>
            {props.line.time}
          </time>
        </td>
        <td
          class={[
            "w-[68px] py-ds-5 pr-ds-10 align-top text-12 whitespace-nowrap",
            severityClass(props.line.level),
          ]}
        >
          {props.line.level}
        </td>
        <td class="py-ds-5 pr-ds-12 align-top text-13 whitespace-pre text-gray-12">
          <button
            type="button"
            aria-expanded={dataExpaned()}
            aria-label={`Attributes for log ${props.line.index + 1}`}
            class="block w-full text-left wrap-anywhere whitespace-pre-wrap"
          >
            {props.line.message}
          </button>
        </td>
      </tr>
      <Show when={expanded()}>
        <tr>
          <td
            colspan={3}
            class="border-b border-l-2 border-log-selection-border border-b-gray-3 pt-ds-10 pr-ds-16 pb-ds-12 pl-ds-12 sm:pl-[182px]"
          >
            <LogAttributes
              entry={props.line.entry}
              query={props.query}
              onFilter={props.onFilter}
              selectedKey={selectedKey()}
              onSelect={selectAttribute}
            />
          </td>
        </tr>
      </Show>
    </>
  );
}
