import { Show, createSignal } from "solid-js";

import Editor from "@/components/Editor";
import { useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

interface QueryEditorProps {
  query: string;
  setQuery: (value: string) => void;

  setInputRef: (input: HTMLElement) => void;
}

type CloseControl = {
  // expression is only for accessability
  expression: string;
  left: number;
  top: number;
};

export default function QueryEditor(props: QueryEditorProps) {
  const label = useHotkeyLabel(appHotkeys.queryEdit);

  let surface!: HTMLDivElement;
  const [close, setClose] = createSignal<CloseControl | null>(null);

  function updateTarget(target: HTMLElement | null) {
    if (!target) {
      setClose(null);
      return;
    }

    const bounds = target.getBoundingClientRect();
    const origin = surface.getBoundingClientRect();
    // The design places an 18px control immediately above the highlight's right edge.
    setClose({
      expression: target.textContent ?? "",
      // TODO: the magic numbers are a joke, fix it with real math
      left: bounds.right - origin.left - 18,
      top: bounds.top - origin.top - 18,
    });
  }

  return (
    <div class="flex h-full min-w-0 flex-1 items-center gap-ds-16 rounded-6 border border-gray-6 bg-bg px-ds-12 focus-within:border-dark-ring">
      <span>LOQL</span>
      <div ref={surface} class="relative flex min-w-0 flex-1">
        <Editor
          value={props.query}
          setValue={props.setQuery}
          setInputRef={props.setInputRef}
          label="LOQL query"
          placeholder="Write a query"
          onTargetChange={updateTarget}
        />
        <Show when={close()}>
          {(control) => (
            <button
              type="button"
              aria-label={`Remove expression ${control().expression}`}
              class="z-10 flex size-ds-18 items-center justify-center rounded-2 bg-transparent text-text-secondary outline-dark-ring"
              style={{
                position: "absolute",
                left: `${control().left}px`,
                top: `${control().top}px`,
              }}
              onPointerDown={(event) => event.preventDefault()}
            >
              <svg aria-hidden="true" width="10" height="10">
                <use href="/icons.svg#close" />
              </svg>
            </button>
          )}
        </Show>
      </div>
      <kbd class="rounded-2 border border-gray-6 px-ds-6 font-sans">{label()}</kbd>
    </div>
  );
}
