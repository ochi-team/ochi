import { createMemo, For, Show } from "solid-js";
import type { JSX } from "@solidjs/web";
import { Alert } from "@kobalte/core/alert";
import type { JsonValue, LogEntry } from "@/client/query";
import LogsSkeleton from "./LogsSkeleton";
import { createNavigatable } from "@/modules/navigation";

const SEVERITY_KEYS = ["level", "lvl", "@level", "severity"];

const DISPLAY_FULL_LINE = true;

interface LogsProps {
  lines: LogEntry[];
  pending: boolean;
  error: string;
  elapsedMs?: number;
  empty?: JSX.Element;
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

        <LogResults lines={props.lines} empty={props.empty} />
        <footer class="flex h-10 shrink-0 items-center justify-between border-t border-gray-6 px-ds-16 text-11 leading-14 text-gray-11">
          <span role="status">
            Showing {props.lines.length} logs
            <Show when={props.elapsedMs !== undefined}>, executed in {props.elapsedMs}ms</Show>
          </span>
        </footer>
      </section>
    </Show>
  );
}

function LogResults(props: { lines: LogEntry[]; empty?: JSX.Element }) {
  const groups = createMemo(() => groupLogs(props.lines));
  const { point, select } = createNavigatable(() => groups().flatMap((group) => group.lines), {
    scrollMarginTop: (line) => line.header!.getBoundingClientRect().height,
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
                    <tr
                      ref={(row) => {
                        line.element = row;
                      }}
                      data-navigation-index={line.index}
                      class="aria-selected:bg-gray-2 [&[aria-selected=true]>td:first-child]:border-log-selection-border"
                    >
                      <td class="w-[116px] border-l-2 border-transparent py-ds-5 pr-ds-8 pl-ds-12 align-top text-12 whitespace-nowrap text-gray-11">
                        <time datetime={line.timestamp} title={line.timestamp}>
                          {line.time}
                        </time>
                      </td>
                      <td
                        class={[
                          "w-[68px] py-ds-5 pr-ds-10 align-top text-12 whitespace-nowrap",
                          severityClass(line.level),
                        ]}
                      >
                        {line.level}
                      </td>
                      <td class="py-ds-5 pr-ds-12 align-top text-13 whitespace-pre text-gray-12">
                        {line.message}
                      </td>
                    </tr>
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
    group.lines.push({ ...line, index, element: null, header: null });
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
    payload = displayFullLine(entry, severityKey);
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
function displayFullLine(entry: LogEntry, severityKey: string | undefined) {
  const payload: string[] = [];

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
