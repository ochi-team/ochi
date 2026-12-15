import { For } from "solid-js";
import { Alert } from "@kobalte/core/alert";
import Button from "@/components/ui/Button";
import type { QuerySyntaxErrorLoc } from "@/client/query";
import { focusEditorLocation } from "@/components/Editor";

interface QueryErrorProps {
  input: HTMLElement | undefined;
  syntaxErrors?: readonly QuerySyntaxErrorLoc[];
}

export default function QueryError(props: QueryErrorProps) {
  return (
    <Alert class="flex flex-col gap-ds-4 empty:hidden">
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
            <Button
              type="button"
              class="pl-ds-6"
              onClick={() => {
                const editor = props.input;
                if (editor) focusEditorLocation(editor, loc.line, loc.col);
              }}
            >
              Line {loc.line}, column {loc.col}
            </Button>
          </div>
        )}
      </For>
    </Alert>
  );
}
