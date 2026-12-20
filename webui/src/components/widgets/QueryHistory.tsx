import { For, Show, createMemo, createSignal } from "solid-js";
import { Button } from "@kobalte/core/button";

import Keycap from "@/components/ui/Keycap";
import { HotkeysProvider, useHotkey, useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { useDismiss } from "@/modules/dialog";

interface HistoryItemsProps {
  history: readonly string[];
  select: (query: string) => void;
}

function HistoryItems(props: HistoryItemsProps) {
  const navigation = createMemo(() => ({
    items: props.history.map((query, index) => ({
      query,
      index,
      element: null as HTMLButtonElement | null,
    })),
    position: 0,
  }));

  useHotkey(appHotkeys.down, () => move(1), { ignoreInputs: false });
  useHotkey(appHotkeys.up, () => move(-1), { ignoreInputs: false });
  useHotkey(
    appHotkeys.select,
    () => {
      const state = navigation();
      const query = state.items[state.position]?.query;
      if (query) props.select(query);
    },
    { ignoreInputs: false },
  );

  function move(delta: number) {
    const state = navigation();
    if (!state.items.length) return;
    const index = Math.max(0, Math.min(state.items.length - 1, state.position + delta));
    highlight(index);
    state.items[index]!.element!.scrollIntoView({ block: "nearest" });
  }

  function point(event: PointerEvent) {
    if (event.pointerType === "touch") return;
    const option = (event.target as Element).closest<HTMLElement>("[data-history-index]");
    if (option) highlight(Number(option.dataset.historyIndex));
  }

  function highlight(index: number) {
    const state = navigation();
    if (state.position === index) return;

    state.items[state.position]!.element!.setAttribute("aria-selected", "false");
    state.items[index]!.element!.setAttribute("aria-selected", "true");
    state.position = index;
  }

  return (
    <div
      // pointer move hits on mouse move,
      // mouse enter would skip it
      onPointerMove={point}
      role="listbox"
      aria-label="Query history"
      class="absolute top-9 right-0 z-10 max-h-80 w-[min(480px,90vw)] overflow-auto rounded-8 border border-gray-6 bg-gray-2 p-ds-12 shadow-xl"
    >
      <For each={navigation().items} fallback={<p>No query history</p>}>
        {(item) => (
          <Button
            ref={(element) => {
              item.element = element;
            }}
            type="button"
            role="option"
            data-history-index={item.index}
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
