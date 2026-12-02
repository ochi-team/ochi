import { fireEvent, render, screen } from "@solidjs/testing-library";
import { createSignal, flush } from "solid-js";
import { expect, test } from "vitest";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import QueryEditor from "./QueryEditor";

function renderSelectionEditor(initial: string) {
  const [query, setQuery] = createSignal(initial);
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
    </HotkeysProvider>
  ));
  flush();

  const editor = screen.getByRole("textbox", { name: "LOQL query" });
  editor.focus();
  return { editor, setQuery };
}

function textPosition(root: HTMLElement, offset: number) {
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
  let remaining = offset;
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    if (remaining <= node.textContent!.length) return { node, offset: remaining };
    remaining -= node.textContent!.length;
  }
  return { node: root, offset: 0 };
}

function selectionOffsets(root: HTMLElement) {
  const selection = window.getSelection()!;
  const range = document.createRange();
  range.selectNodeContents(root);
  range.setEnd(selection.anchorNode!, selection.anchorOffset);
  const anchor = range.toString().length;
  range.selectNodeContents(root);
  range.setEnd(selection.focusNode!, selection.focusOffset);
  return { anchor, focus: range.toString().length };
}

test.each([
  { html: "<div>tenant=42</div><div>AND level=ERROR</div>", query: "tenant=42 AND level=ERROR" },
  { html: "tenant=42<br>AND level=ERROR", query: "tenant=42 AND level=ERROR" },
  { html: "tenant=42\r\nAND level=ERROR", query: "tenant=42 AND level=ERROR" },
  { html: "<div>tenant=42</div>", query: "tenant=42" },
])("QueryEditor flattens browser line markup: $html", ({ html, query }) => {
  const { editor } = renderSelectionEditor("tenant=42");
  editor.innerHTML = html;
  const end = textPosition(editor, editor.textContent!.length);
  window.getSelection()!.setBaseAndExtent(end.node, end.offset, end.node, end.offset);
  fireEvent.input(editor);
  flush();

  expect(editor.textContent).toBe(query);
  expect(editor.querySelector("div, p, br")).toBeNull();
  expect(selectionOffsets(editor)).toEqual({ anchor: query.length, focus: query.length });
});

test.each([
  { initial: "", next: "tenant=42", anchor: 0, focus: 0 },
  { initial: "tenant=42", next: "tenant=43 AND level=ERROR", anchor: 9, focus: 9 },
  { initial: "key='😀é'", next: "key='😀ø'", anchor: 5, focus: 8 },
  { initial: "tenant=42", next: "tenant=43", anchor: 2, focus: 8 },
  { initial: "tenant=42", next: "tenant=43", anchor: 8, focus: 2 },
  { initial: "tenant=42", next: "a=1", anchor: 9, focus: 4 },
  { initial: "tenant=42", next: "", anchor: 2, focus: 8 },
])(
  "QueryEditor preserves selection offsets across replacement: %j",
  ({ initial, next, anchor, focus }) => {
    const { editor, setQuery } = renderSelectionEditor(initial);
    const selection = window.getSelection()!;
    const start = textPosition(editor, anchor);
    const end = textPosition(editor, focus);
    selection.setBaseAndExtent(start.node, start.offset, end.node, end.offset);

    setQuery(next);
    flush();

    expect(selectionOffsets(editor)).toEqual({
      anchor: Math.min(anchor, next.length),
      focus: Math.min(focus, next.length),
    });
  },
);

test.each([
  {
    query: "  tenant = 42 aNd (level!=ERROR OR key!~'😀 <span>')  ",
    roles: [
      ["key", "tenant"],
      ["operator", "="],
      ["value", "42"],
      ["and", "aNd"],
      ["key", "level"],
      ["operator", "!="],
      ["value", "ERROR"],
      ["or", "OR"],
      ["key", "key"],
      ["operator", "!~"],
      ["value", "'😀 <span>'"],
    ],
  },
  {
    query: "[-15m, now] {tag~'a|b'} key=2 | ignored=3 AND other=4",
    roles: [
      ["key", "tag"],
      ["operator", "~"],
      ["value", "'a|b'"],
      ["key", "key"],
      ["operator", "="],
      ["value", "2"],
    ],
  },
  {
    query: "a=1 b=2 unfinished=",
    roles: [
      ["key", "a"],
      ["operator", "="],
      ["value", "1"],
      ["key", "b"],
      ["operator", "="],
      ["value", "2"],
    ],
  },
  { query: "// raw\n(unclosed=1 AND key=2", roles: [] },
])("QueryEditor renders lossless syntax roles: $query", ({ query, roles }) => {
  const { editor, setQuery } = renderSelectionEditor(query);
  for (const source of [query, "", query]) {
    setQuery(source);
    flush();

    expect(editor.textContent).toBe(source);
    const spans = [...editor.querySelectorAll<HTMLElement>("[data-query-role]")];
    expect(spans.map((span) => [span.dataset.queryRole, span.textContent])).toEqual(
      source ? roles : [],
    );
    for (const span of spans) {
      expect(span.textContent).toBe(
        source.slice(Number(span.dataset.sourceStart), Number(span.dataset.sourceEnd)),
      );
    }
  }
});
