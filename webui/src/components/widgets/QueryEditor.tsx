import { createEffect } from "solid-js";

import { useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

interface QueryEditorProps {
  query: string;
  setQuery: (value: string) => void;

  setInputRef: (input: HTMLElement) => void;
}

export default function QueryEditor(props: QueryEditorProps) {
  const label = useHotkeyLabel(appHotkeys.queryEdit);

  let editor!: HTMLDivElement;

  createEffect(
    () => props.query,
    (query) => {
      if (editor.textContent !== query) editor.textContent = query;
    },
  );

  return (
    <div class="flex h-full min-w-0 flex-1 items-center gap-ds-16 rounded-6 border border-gray-6 bg-bg px-ds-12 focus-within:border-dark-ring">
      <span>LOQL</span>
      <div
        ref={(element) => {
          editor = element;
          props.setInputRef(element);
        }}
        contenteditable="plaintext-only"
        role="textbox"
        aria-label="LOQL query"
        aria-placeholder="Write a query"
        data-placeholder="Write a query"
        onInput={(event) => props.setQuery(event.currentTarget.textContent ?? "")}
        class="min-w-0 flex-1 overflow-x-auto bg-transparent font-mono text-13 whitespace-pre text-gray-12 outline-none! empty:before:pointer-events-none empty:before:text-gray-11 empty:before:content-[attr(data-placeholder)]"
        spellcheck="false"
      />
      <kbd class="rounded-2 border border-gray-6 px-ds-6 font-sans">{label()}</kbd>
    </div>
  );
}
