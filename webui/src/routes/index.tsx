import HotkeySheet from "@/components/HotkeySheet";
import { Link } from "@kobalte/core/link";
import { config } from "@/config";
import { Title } from "@solidjs/meta";
import { createSignal, onCleanup } from "solid-js";
import {
  toggleAttributeFilter,
  setQueryExtractingRange,
  setRangeSubstitutingQuery,
} from "@/modules/query";
import {
  queryLogs,
  QuerySyntaxError,
  type QuerySyntaxErrorLoc,
  type LogEntry,
} from "../client/query";
import Query from "../components/widgets/Query";
import Logs from "../components/widgets/Logs";
import Example from "../components/widgets/Example";

export default function Home() {
  const [query, setQuery] = createSignal("");
  const [range, setRange] = createSignal("");

  const [lines, setLines] = createSignal<LogEntry[]>([]);
  const [pending, setPending] = createSignal(false);
  const [elapsedMs, setElapsedMs] = createSignal<number>();
  const [error, setError] = createSignal("");
  const [syntaxErrors, setSyntaxErrors] = createSignal<QuerySyntaxErrorLoc[]>([]);

  // sets query and time range
  function updateQuery(value: string) {
    setSyntaxErrors([]);
    const next = setQueryExtractingRange(value);
    setQuery(next.query);
    setRange(next.range);
  }

  function updateRange(value: string) {
    setSyntaxErrors([]);
    const next = setRangeSubstitutingQuery(query(), value);
    setRange(next.range);
    setQuery(next.query);
  }

  let controller: AbortController | undefined;

  async function runQuery() {
    const value = query().trim();
    if (!value) return;

    controller?.abort();
    const request = new AbortController();
    controller = request;

    setPending(true);
    setError("");
    setSyntaxErrors([]);
    const startedAt = performance.now();
    try {
      const response = await queryLogs({ query: value, signal: request.signal });
      if (request.signal.aborted) return;

      setElapsedMs(Math.round(performance.now() - startedAt));
      setLines(response.lines);
      return value;
    } catch (err) {
      if (request.signal.aborted) return;

      if (err instanceof QuerySyntaxError) {
        if (query() === value) {
          setSyntaxErrors(err.locs);
        }
      } else {
        setError(err instanceof Error ? err.message : String(err));
      }
    } finally {
      // if it's the latest request
      if (controller === request) setPending(false);
    }
  }

  function initialContent() {
    if (elapsedMs() === undefined && !pending() && !error()) {
      return <Example setQuery={updateQuery} />;
    }
  }

  onCleanup(() => controller?.abort());

  return (
    <main class="flex h-dvh min-h-[540px] flex-col overflow-hidden bg-bg font-sans text-12 leading-16 tracking-[-0.01em] text-gray-11">
      <Title>Ochi · Query</Title>
      <header class="flex h-12 shrink-0 items-center gap-ds-24 border-b border-gray-6 bg-gray-2 px-ds-16">
        <img src="/ochi.svg" alt="Ochi" class="h-[47px] w-[104px] object-contain" />
        <span class="ml-auto font-mono text-gray-12">{config.ochiHost}</span>
        <Link
          href="https://ochi.dev/docs/reference/loql/"
          target="_blank"
          rel="noreferrer"
          class="flex items-center gap-ds-6 text-16 hover:text-gray-12"
        >
          Docs{" "}
          <span aria-hidden="true" class="text-14">
            ↗
          </span>
        </Link>
      </header>
      <Query
        query={query()}
        setQuery={updateQuery}
        range={range()}
        setRange={updateRange}
        runQuery={runQuery}
        syntaxErrors={syntaxErrors()}
      />
      <Logs
        lines={lines()}
        pending={pending()}
        error={error()}
        elapsedMs={elapsedMs()}
        empty={initialContent()}
        query={query()}
        onFilter={(key, value, exclude) =>
          updateQuery(toggleAttributeFilter(query(), key, value, exclude))
        }
      />
      <HotkeySheet />
    </main>
  );
}
