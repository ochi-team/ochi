import { createMemo, For, Show } from "solid-js";
import { Alert } from "@kobalte/core/alert";
import type { JsonValue, LogEntry } from "@/client/query";
import LogsSkeleton from "./LogsSkeleton";
import { useHotkey } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

const SEVERITY_KEYS = ["level", "lvl", "@level", "severity"];

interface LogsProps {
  lines: LogEntry[];
  pending: boolean;
  error: string;
  elapsedMs?: number;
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

        <LogResults lines={props.lines} />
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

function LogResults(props: { lines: LogEntry[] }) {
  const navigation = createMemo(() => {
    const groups = groupLogs(props.lines);
    return {
      groups,
      rows: groups.flatMap((group) => group.lines),
      position: -1,
      active: null as HTMLTableRowElement | null,
    };
  });
  let scroller!: HTMLDivElement;

  function select(row: HTMLTableRowElement | null) {
    const state = navigation();
    if (state.active === row) return;
    state.active?.removeAttribute("aria-selected");
    row?.setAttribute("aria-selected", "true");
    state.active = row;
  }

  function move(delta: number) {
    const state = navigation();
    if (!state.rows.length) return;
    let index = 0;
    if (state.position >= 0) {
      index = Math.max(0, Math.min(state.rows.length - 1, state.position + delta));
    }
    const row = state.rows[index]!.row!;

    const bounds = row.getBoundingClientRect();
    const viewport = scroller.getBoundingClientRect();
    const header = row.parentElement!.querySelector("th")!;
    const top = viewport.top + header.getBoundingClientRect().height;
    let scrollDelta = 0;
    if (bounds.top < top) scrollDelta = bounds.top - top;
    else if (bounds.bottom > viewport.bottom) scrollDelta = bounds.bottom - viewport.bottom;
    state.position = index;
    select(row);
    if (scrollDelta) scroller.scrollTop = Math.floor(scroller.scrollTop + scrollDelta);
  }

  function point(event: PointerEvent) {
    if (event.pointerType === "touch") return;
    const row = (event.target as Element).closest<HTMLTableRowElement>("tr[data-log-index]");
    if (row) navigation().position = Number(row.dataset.logIndex);
    select(row);
  }

  useHotkey(appHotkeys.down, () => move(1));
  useHotkey(appHotkeys.up, () => move(-1));

  return (
    <div
      ref={scroller}
      class="min-h-0 flex-1 overflow-auto"
      tabindex={0}
      onPointerMove={point}
      onPointerLeave={() => select(null)}
    >
      <Show when={props.lines.length} fallback={<p class="p-ds-16">No logs</p>}>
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
          <For each={navigation().groups}>
            {(group) => (
              <tbody>
                <tr>
                  <th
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
                        line.row = row;
                      }}
                      data-log-index={line.index}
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
  row: HTMLTableRowElement | null;
};

function groupLogs(lines: LogEntry[]) {
  const groups: Group[] = [];
  for (const [index, entry] of lines.entries()) {
    const line = { ...logRow(entry), index, row: null };
    let group = groups.at(-1);
    if (!group || group.date !== line.date) {
      group = { date: line.date, lines: [] };
      groups.push(group);
    }
    group.lines.push(line);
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

  const payload: string[] = [];
  if (entry._msg != null) payload.push(textValue(entry._msg));
  for (const [key, value] of Object.entries(entry)) {
    if (key === "_time" || key === "_msg" || key === severityKey) continue;
    payload.push(`${key}=${textValue(value)}`);
  }
  return { date: day, timestamp, time, level, message: payload.join(" ") };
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
