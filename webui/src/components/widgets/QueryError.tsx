import { For } from "solid-js";
import type { QuerySyntaxErrorLoc } from "@/client/query";
import { focusEditorLocation } from "@/components/Editor";

interface QueryErrorProps {
  input: HTMLElement | undefined;
  syntaxErrors?: readonly QuerySyntaxErrorLoc[];
}

export default function QueryError(props: QueryErrorProps) {
  return (
    <div role="alert" class="flex flex-col gap-ds-4 empty:hidden">
      <For each={props.syntaxErrors ?? []}>
        {(loc) => (
          <div class="flex min-h-[30px] shrink-0 flex-wrap items-center gap-ds-10 pl-ds-12 leading-20">
            <svg
              aria-hidden="true"
              width="16"
              height="16"
              class="shrink-0 text-status-error-border"
            >
              <use href="/icons.svg#error" />
            </svg>
            <span class="text-13 font-semibold text-status-error-border">Syntax error</span>
            <span class="text-13 text-gray-12">{loc.msg}</span>
            <button
              type="button"
              class="min-h-6 rounded-2 pl-ds-6 font-mono text-12 text-gray-11 hover:text-gray-12 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-dark-ring"
              onClick={() => {
                const editor = props.input;
                if (editor) focusEditorLocation(editor, loc.line, loc.col);
              }}
            >
              Line {loc.line}, column {loc.col}
            </button>
          </div>
        )}
      </For>
    </div>
  );
}
