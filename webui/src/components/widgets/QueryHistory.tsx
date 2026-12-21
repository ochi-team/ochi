import { For, Show, createSignal } from "solid-js";
import { Button } from "@kobalte/core/button";

import Keycap from "@/components/ui/Keycap";
import { HotkeysProvider, useHotkey, useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { useDismiss } from "@/modules/dialog";
import { createNavigatable } from "@/modules/navigation";

interface HistoryItemsProps {
  history: readonly string[];
  select: (query: string) => void;
}

function HistoryItems(props: HistoryItemsProps) {
  const { items, current, point, select } = createNavigatable(
    () =>
      props.history.map((query, index) => ({
        query,
        index,
        element: null as HTMLButtonElement | null,
      })),
    { initialPosition: 0, ignoreInputs: false },
  );

  useHotkey(
    appHotkeys.select,
    () => {
      const query = current()?.query;
      if (query) props.select(query);
    },
    { ignoreInputs: false },
  );

  return (
    <div
      // pointer move hits on mouse move,
      // mouse enter would skip it
      onPointerMove={point}
      onPointerLeave={() => select(null)}
      role="listbox"
      aria-label="Query history"
      class="absolute top-9 right-0 z-10 max-h-80 w-[min(480px,90vw)] overflow-auto rounded-8 border border-gray-6 bg-gray-2 p-ds-12 shadow-xl"
    >
      <For each={items()} fallback={<p>No query history</p>}>
        {(item) => (
          <Button
            ref={(element) => {
              item.element = element;
            }}
            type="button"
            role="option"
            data-navigation-index={item.index}
            // 0 is default, then it overrides it using point or move actions
            aria-selected={item.index === 0 ? "true" : "false"}
            class="block w-full rounded-4 p-ds-8 text-left font-mono aria-selected:bg-gray-3"
            onClick={() => props.select(item.query)}
          >
            {item.query}
          </Button>
        )}
      </For>
    </div>
  );
}

interface QueryHistoryProps {
  // histoey data to display
  history: readonly string[];
  // set the query from the history to input element
  setQuery: (value: string) => void;
  // input reference itself to focus it right after setting a query
  input: HTMLElement | undefined;
}

export default function QueryHistory(props: QueryHistoryProps) {
  let root: HTMLDetailsElement | undefined;
  const [open, setOpen] = createSignal(false);
  const label = useHotkeyLabel(appHotkeys.historyOpen);

  const close = () => setOpen(false);
  const show = () => setOpen(true);
  const select = (query: string) => {
    props.setQuery(query);
    close();
    props.input?.focus();
  };

  useHotkey(appHotkeys.historyOpen, show);
  useDismiss(() => root, close, appHotkeys.historyOpen, { scope: "history" });

  return (
    <details
      class="relative ml-auto"
      ref={(el) => {
        root = el;
      }}
      open={open()}
    >
      <summary
        class="flex cursor-pointer list-none items-center gap-ds-8 px-ds-8 text-16"
        onClick={(event) => {
          event.preventDefault();
          if (open()) close();
          else show();
        }}
      >
        <svg aria-hidden="true" width="14" height="14" class="shrink-0">
          <use href="/icons.svg#history" />
        </svg>
        History
        <Keycap label={label()} />
      </summary>
      <Show when={open()}>
        <HotkeysProvider scope="history" exclusive>
          <HistoryItems history={props.history} select={select} />
        </HotkeysProvider>
      </Show>
    </details>
  );
}
