import { createMemo, createSignal, onSettled } from "solid-js";
import type { QuerySyntaxErrorLoc } from "@/client/query";

import { queryTimeRangeRegex } from "@/modules/query";
import { loadQueryHistory, pushQueryHistory } from "@/modules/queryHistory";

import QueryError from "./QueryError";

import Keycap from "@/components/Keycap";
import { HotkeysProvider, useHotkey, useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import QueryHistory from "@/components/widgets/QueryHistory";
import QueryTimePresets from "@/components/widgets/QueryTimePresets";
import QueryEditor from "./QueryEditor";

const DEFAULT_QUERY = "[-5m, now]";

interface QueryProps {
  range: string;
  setRange: (value: string) => void;

  query: string;
  setQuery: (value: string) => void;

  runQuery: () => Promise<string | undefined>;
  syntaxErrors?: readonly QuerySyntaxErrorLoc[];
}

export default function Query(props: QueryProps) {
  return (
    <HotkeysProvider scope="query">
      <QueryControls {...props} />
    </HotkeysProvider>
  );
}

function QueryControls(props: QueryProps) {
  const runLabel = useHotkeyLabel(appHotkeys.queryRun);
  const [running, setRunning] = createSignal(false);
  const [history, setHistory] = createSignal<readonly string[]>([]);
  const [input, setInput] = createSignal<HTMLElement>();

  const queryHasTimeRange = createMemo(() =>
    props.query ? queryTimeRangeRegex.test(props.query) : true,
  );

  const run = async () => {
    if (!props.query || running()) return;
    setRunning(true);

    try {
      const executedQuery: string | undefined = await props.runQuery();
      if (executedQuery) setHistory(pushQueryHistory(executedQuery));
    } finally {
      setRunning(false);
    }
  };

  onSettled(() => {
    setHistory(loadQueryHistory());
    props.setQuery(DEFAULT_QUERY);
  });

  useHotkey(appHotkeys.queryRun, run);
  useHotkey(appHotkeys.queryEdit, () => input()?.focus());
  useHotkey(appHotkeys.queryClose, () => input()?.blur());

  return (
    <section
      aria-label="Query controls"
      class="flex min-h-40 shrink-0 flex-col gap-ds-10 border-b border-gray-6 bg-gray-2 px-ds-16 py-ds-12"
    >
      <form
        class="flex h-16 shrink-0 items-center gap-ds-12"
        onSubmit={(event) => {
          event.preventDefault();
          return run();
        }}
      >
        <QueryEditor
          query={props.query}
          setQuery={props.setQuery}
          setInputRef={setInput}
          syntaxErrors={props.syntaxErrors}
        />
        <button
          type="submit"
          disabled={!props.query.trim() || running()}
          class="group flex h-9 w-36 shrink-0 items-center justify-center gap-ds-8 rounded-6 border border-gray-6 bg-dark-primary text-dark-primary-foreground enabled:border-dark-primary enabled:hover:brightness-110 disabled:bg-gray-3 disabled:text-gray-11 disabled:opacity-45"
        >
          <svg aria-hidden="true" width="12" height="12" class="shrink-0">
            <use href="/icons.svg#play" />
          </svg>
          <span class="text-14 font-medium">{running() ? "Running" : "Run"}</span>
          <Keycap label={runLabel()} />
        </button>
      </form>
      <QueryError input={input()} syntaxErrors={props.syntaxErrors} />
      <div class="flex h-7 items-center gap-ds-8">
        <QueryTimePresets
          range={props.range}
          setRange={props.setRange}
          queryHasRangeToReplace={queryHasTimeRange()}
        />
        <QueryHistory history={history()} input={input()} setQuery={props.setQuery} />
      </div>
    </section>
  );
}
