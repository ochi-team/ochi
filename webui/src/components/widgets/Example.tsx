import { createEffect, createMemo, createSignal, onCleanup, Show } from "solid-js";
import { exampleQuery } from "@/client/example";
import { createExampleOnboard } from "@/modules/onboard";
import { parseQuerySyntax } from "@/modules/querySyntax";

interface ExampleProps {
  setQuery: (query: string) => void;
}

export default function Example(props: ExampleProps) {
  const onboard = createExampleOnboard();
  const [query, setQuery] = createSignal<string | null>(null);
  const anatomy = createMemo(() => exampleAnatomy(query() ?? ""));
  const controller = new AbortController();

  createEffect(
    () => onboard.pending() && !query(),
    (pending) => {
      if (!pending) return;
      exampleQuery(controller.signal)
        .then(setQuery)
        .catch((err) => {
          if (!controller.signal.aborted) console.error("failed to load example query", err);
        });
    },
  );
  onCleanup(() => controller.abort());

  async function useExample() {
    const value = query();
    if (!value) return;

    props.setQuery(value);
    onboard.complete();
  }

  return (
    <Show when={onboard.pending() && query()}>
      <div class="flex min-h-full flex-1 items-center justify-center bg-query-glow px-ds-16 py-ds-24">
        <section
          aria-label="Example query"
          class="flex w-full max-w-[640px] flex-col items-start gap-ds-16 pb-ds-60"
        >
          <h2 class="text-24 leading-32 font-bold text-gray-12">Run a query</h2>
          <p class="text-13 leading-20">We pre-loaded a sample from your data, try</p>
          <div class="flex w-full flex-col gap-ds-16">
            <pre class="w-full rounded-6 border border-gray-6 bg-gray-2 p-ds-12 font-mono text-13 leading-20 [overflow-wrap:anywhere] whitespace-pre-wrap text-gray-12">
              {query()}
            </pre>
            <button
              type="button"
              class="flex h-8 shrink-0 items-center gap-ds-8 self-start rounded-6 border border-chart-bar px-ds-12 py-ds-4 text-13 leading-16 text-dark-ring hover:bg-dark-accent"
              onClick={useExample}
            >
              Use example
              <svg aria-hidden="true" width="14" height="14" viewBox="0 0 14 14" class="shrink-0">
                <use href="/icons.svg#arrow-right" />
              </svg>
            </button>
            <div class="flex w-full flex-col gap-ds-8 border-t border-gray-6 pt-ds-16">
              <h3 class="text-12 leading-16">LOQL anatomy</h3>
              <dl class="flex flex-wrap items-start gap-ds-16 text-12 leading-16">
                <div class="flex w-[100px] flex-col-reverse gap-ds-4 [overflow-wrap:anywhere]">
                  <dt>Time window</dt>
                  <dd class="font-mono text-dark-ring">{anatomy().time}</dd>
                </div>
                <div class="flex w-[260px] max-w-full flex-col-reverse gap-ds-4 [overflow-wrap:anywhere]">
                  <dt>Tags · indexed selectors, faster than fields</dt>
                  <dd class="font-mono text-dark-accent-foreground">{anatomy().tags}</dd>
                </div>
                <Show when={anatomy().fields}>
                  <div class="flex min-w-0 flex-1 flex-col-reverse gap-ds-4 [overflow-wrap:anywhere]">
                    <dt>Fields · optional filter to narrow output</dt>
                    <dd class="font-mono text-gray-12">{anatomy().fields}</dd>
                  </div>
                </Show>
              </dl>
            </div>
          </div>
        </section>
      </div>
    </Show>
  );
}

function exampleAnatomy(query: string) {
  const parts = { time: "", tags: "", fields: "" };

  for (const region of parseQuerySyntax(query).regions) {
    const value = query.slice(region.start, region.end).trim();
    switch (region.kind) {
      case "timeRange":
        parts.time = value;
        break;
      case "tagBlock":
        parts.tags = value;
        break;
      case "queryExpression":
        parts.fields = value;
        break;
    }
  }

  return parts;
}
