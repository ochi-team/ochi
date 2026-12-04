import { render, screen } from "@solidjs/testing-library";
import { createSignal, flush } from "solid-js";
import { expect, test, vi } from "vitest";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import QueryEditor from "./QueryEditor";

function renderSelectionEditor(initial: string) {
  const [query, setQuery] = createSignal(initial);
  const onChange = vi.fn((value: string) => setQuery(value));
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <QueryEditor query={query()} setQuery={onChange} setInputRef={() => {}} />
    </HotkeysProvider>
  ));
  flush();

  const editor = screen.getByRole("textbox", { name: "LOQL query" });
  editor.focus();
  return { editor, query, setQuery, onChange };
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

function selectSource(root: HTMLElement, anchor: number, focus: number) {
  const start = textPosition(root, anchor);
  const end = textPosition(root, focus);
  window.getSelection()!.setBaseAndExtent(start.node, start.offset, end.node, end.offset);
}

function clipboardEvent(type: string, plain = "") {
  const event = new Event(type, { bubbles: true, cancelable: true });
  const clipboardData = {
    getData: vi.fn((format: string) => (format === "text/plain" ? plain : "<b>HTML</b>")),
    setData: vi.fn(),
  };
  Object.defineProperty(event, "clipboardData", { value: clipboardData });
  return { event, clipboardData };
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
  { initial: "", anchor: 0, focus: 0, paste: "tenant=42", next: "tenant=42", caret: 9 },
  { initial: "tenant=42", anchor: 9, focus: 7, paste: "42", next: "tenant=42", caret: 9 },
  { initial: "a=1 AND b=2", anchor: 2, focus: 9, paste: "'😀'", next: "a='😀'=2", caret: 6 },
  {
    initial: "a=1",
    anchor: 3,
    focus: 0,
    paste: "<b>x</b>\r\ny=2\nz=3",
    next: "<b>x</b> y=2 z=3",
    caret: 16,
  },
])(
  "QueryEditor pastes only plain source text: %j",
  ({ initial, anchor, focus, paste, next, caret }) => {
    const { editor, query, onChange } = renderSelectionEditor(initial);
    selectSource(editor, anchor, focus);
    const { event, clipboardData } = clipboardEvent("paste", paste);
    editor.dispatchEvent(event);
    flush();

    expect(clipboardData.getData).toHaveBeenCalledWith("text/plain");
    expect(query()).toBe(next);
    expect(onChange.mock.calls).toEqual([[next]]);
    expect(editor.textContent).toBe(next);

    // confirm paste happened and selection is reset
    expect(selectionOffsets(editor)).toEqual({ anchor: caret, focus: caret });
  },
);

test.each([
  { type: "copy", anchor: 2, focus: 12 },
  { type: "copy", anchor: 12, focus: 2 },
  { type: "cut", anchor: 2, focus: 12 },
  { type: "cut", anchor: 12, focus: 2 },
])("QueryEditor transfers selected source across syntax spans: %j", ({ type, anchor, focus }) => {
  const initial = "a='😀' AND b=2";
  const { editor, query, onChange } = renderSelectionEditor(initial);
  selectSource(editor, anchor, focus);
  const { event, clipboardData } = clipboardEvent(type);
  editor.dispatchEvent(event);
  flush();

  const expectedQuery = type === "cut" ? initial.slice(0, 2) + initial.slice(12) : initial;
  const expecedSelection = type === "cut" ? { anchor: 2, focus: 2 } : { anchor, focus };
  const expectedChangeCalls = type === "cut" ? [[query()]] : [];

  expect(clipboardData.setData.mock.calls).toEqual([["text/plain", initial.slice(2, 12)]]);
  expect(query()).toBe(expectedQuery);
  expect(editor.textContent).toBe(query());
  expect(selectionOffsets(editor)).toEqual(expecedSelection);
  expect(onChange.mock.calls).toEqual(expectedChangeCalls);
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

test.each([
  {
    initial: "name=x",
    updates: ["name='に'", "name='日本'"],
    final: "name='日本'",
    expectedKey: "name",
    expectedValue: "'日本'",
  },
  {
    initial: "",
    updates: ["に", "日本😀"],
    final: "日本😀",
    expectedKey: undefined,
    expectedValue: undefined,
  },
  {
    initial: "name=x",
    updates: ["name=に", "name=x"],
    final: "name=x",
    expectedKey: "name",
    expectedValue: "x",
  },
])(
  "QueryEditor commits composition without replacing active DOM: %j",
  ({ initial, updates, final, expectedKey, expectedValue }) => {
    const { editor, query, onChange } = renderSelectionEditor(initial);
    // start composition input
    editor.dispatchEvent(new CompositionEvent("compositionstart", { bubbles: true }));

    const composingNode = document.createTextNode(initial);
    editor.replaceChildren(composingNode);
    for (const value of updates) {
      composingNode.textContent = value;
      // put caret to the end
      selectSource(editor, value.length, value.length);
      editor.dispatchEvent(
        new InputEvent("input", {
          bubbles: true,
          inputType: "insertCompositionText",
          isComposing: true,
        }),
      );
      flush();

      // composition is in progress, text wasn't updated in the query yet
      expect(onChange).not.toHaveBeenCalled();
    }

    editor.dispatchEvent(new CompositionEvent("compositionend", { bubbles: true }));
    flush();

    expect(query()).toBe(final);
    expect(editor.textContent).toBe(final);

    editor.dispatchEvent(
      new InputEvent("input", {
        bubbles: true,
        inputType: "insertText",
      }),
    );
    flush();

    expect(query()).toBe(final);
    expect(editor.textContent).toBe(final);
    expect(onChange.mock.calls).toEqual([[final]]);
    expect(selectionOffsets(editor)).toEqual({ anchor: final.length, focus: final.length });

    expect(editor.querySelector("[data-query-role='key']")?.textContent).toBe(expectedKey);
    expect(editor.querySelector("[data-query-role='value']")?.textContent).toBe(expectedValue);
  },
);
