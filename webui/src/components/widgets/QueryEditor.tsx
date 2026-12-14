import Editor from "@/components/Editor";
import type { QuerySyntaxErrorLoc } from "@/client/query";
import { useHotkeyLabel } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

interface QueryEditorProps {
  query: string;
  setQuery: (value: string) => void;

  setInputRef: (input: HTMLElement) => void;
  syntaxErrors?: readonly QuerySyntaxErrorLoc[];
}

export default function QueryEditor(props: QueryEditorProps) {
  const label = useHotkeyLabel(appHotkeys.queryEdit);

  return (
    <div
      class={[
        "flex h-full min-w-0 flex-1 items-center gap-ds-16 rounded-6 border bg-bg px-ds-12",
        {
          "border-status-error-border": !!props.syntaxErrors?.length,
          "border-gray-6 focus-within:border-dark-ring": !props.syntaxErrors?.length,
        },
      ]}
    >
      <span>LOQL</span>
      <Editor
        value={props.query}
        setValue={props.setQuery}
        setInputRef={props.setInputRef}
        syntaxErrors={props.syntaxErrors}
        label="LOQL query"
        placeholder="Write a query"
      />
      <kbd class="rounded-2 border border-gray-6 px-ds-6 font-sans">{label()}</kbd>
    </div>
  );
}
