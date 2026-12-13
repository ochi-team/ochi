import { render, screen } from "@solidjs/testing-library";
import { createSignal, flush } from "solid-js";
import { expect, test, vi } from "vitest";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import { pushModBackspace } from "@/tests/events";

import QueryEditor from "./QueryEditor";

function renderSelectionEditor(initial: string, customHotkeys = {}) {
  const [query, setQuery] = createSignal(initial);
  const onChange = vi.fn((value: string) => setQuery(value));
  const { unmount } = render(() => (
    <HotkeysProvider scope="query" appHotkeys={appHotkeys} customHotkeys={customHotkeys}>
      <QueryEditor query={query()} setQuery={onChange} setInputRef={() => {}} />
    </HotkeysProvider>
  ));
  flush();

  const editor = screen.getByRole("textbox", { name: "LOQL query" });
  editor.focus();
  return { editor, query, setQuery, onChange, unmount };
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
  { key: "(", open: "(", close: ")" },
  { key: ")", open: "(", close: ")" },
  { key: "{", open: "{", close: "}" },
  { key: "}", open: "{", close: "}" },
  { key: '"', open: '"', close: '"' },
  { key: "'", open: "'", close: "'" },
])("QueryEditor surrounds selected text with $key", ({ key, open, close }) => {
  const initial = "a='😀' AND b=2";
  for (const [anchor, focus] of [
    [2, 12],
    [12, 2],
    [0, initial.length],
  ]) {
    const { editor, query, onChange, unmount } = renderSelectionEditor(initial);
    selectSource(editor, anchor, focus);
    const start = Math.min(anchor, focus);
    const end = Math.max(anchor, focus);
    const selected = initial.slice(start, end);
    const next = initial.slice(0, start) + open + selected + close + initial.slice(end);
    const event = new KeyboardEvent("keydown", {
      bubbles: true,
      cancelable: true,
      key,
      shiftKey: true,
    });
    editor.dispatchEvent(event);
    flush();
    expect(event.defaultPrevented).toBe(true);
    expect([query(), editor.textContent, window.getSelection()!.toString()]).toEqual([
      next,
      next,
      selected,
    ]);
    expect(onChange.mock.calls).toEqual([[next]]);

    // undo
    editor.dispatchEvent(
      new KeyboardEvent("keydown", {
        bubbles: true,
        cancelable: true,
        key: "z",
        metaKey: true,
      }),
    );
    flush();
    expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
      initial,
      initial,
      { anchor, focus },
    ]);
    expect(onChange.mock.calls).toEqual([[next], [initial]]);
    unmount();
  }
});

test.each([
  { key: "(", close: ")", balanced: "(a=1)" },
  { key: "{", close: "}", balanced: "{a=1}" },
  { key: '"', close: '"', balanced: 'a="x"' },
  { key: "'", close: "'", balanced: "a='x'" },
])("QueryEditor auto-pairs $key in balanced queries", ({ key, close, balanced }) => {
  for (const initial of ["", balanced]) {
    const { editor, query, unmount } = renderSelectionEditor(initial);
    const caret = initial.length;
    selectSource(editor, caret, caret);
    const event = new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true });
    editor.dispatchEvent(event);
    flush();

    const next = initial + key + close;
    expect(event.defaultPrevented).toBe(true);
    expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
      next,
      next,
      { anchor: caret + 1, focus: caret + 1 },
    ]);

    // undo returns it back to initial
    editor.dispatchEvent(new KeyboardEvent("keydown", { key: "z", ctrlKey: true, bubbles: true }));
    flush();
    expect([query(), selectionOffsets(editor)]).toEqual([initial, { anchor: caret, focus: caret }]);
    unmount();
  }
});

test.each(["(a=1", "{a=1", 'a="x', "a='x", "(()", ")(", "({)}", "a='", 'a="'])(
  "QueryEditor does not auto-pair in invalid query %s",
  (initial) => {
    const { editor, query, unmount } = renderSelectionEditor(initial);
    const caret = initial.length;
    selectSource(editor, caret, caret);
    const event = new KeyboardEvent("keydown", { key: "(", bubbles: true, cancelable: true });
    editor.dispatchEvent(event);
    flush();

    expect(event.defaultPrevented).toBe(false);
    expect(query()).toBe(initial);
    unmount();
  },
);

test.each([
  { source: 'a="x"', caret: 2 },
  { source: 'a="x\\\"y"', caret: 5 },
])("QueryEditor does not skip opening or escaped quotes: %j", ({ source, caret }) => {
  const { editor, query } = renderSelectionEditor(source);
  selectSource(editor, caret, caret);
  editor.dispatchEvent(new KeyboardEvent("keydown", { key: '"', bubbles: true, cancelable: true }));
  flush();
  const next = source.slice(0, caret) + '""' + source.slice(caret);
  expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
    next,
    next,
    { anchor: caret + 1, focus: caret + 1 },
  ]);
});

test.each(["Backspace", "Delete"])("QueryEditor removes empty pairs with %s", (key) => {
  for (const [initial, caret, next] of [
    ["(df = 11 ())", 10, "(df = 11 )"],
    ["()", 1, ""],
    ["{}", 1, ""],
    ['""', 1, ""],
    ["''", 1, ""],
  ] as const) {
    const { editor, query, unmount } = renderSelectionEditor(initial);
    selectSource(editor, caret, caret);
    const event = new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true });
    editor.dispatchEvent(event);
    flush();
    expect(event.defaultPrevented).toBe(true);
    expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
      next,
      next,
      { anchor: caret - 1, focus: caret - 1 },
    ]);

    // undo returns back to initial
    editor.dispatchEvent(new KeyboardEvent("keydown", { key: "z", ctrlKey: true, bubbles: true }));
    flush();
    expect([query(), selectionOffsets(editor)]).toEqual([initial, { anchor: caret, focus: caret }]);
    unmount();
  }
});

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
      ["group-open", "("],
      ["key", "level"],
      ["operator", "!="],
      ["value", "ERROR"],
      ["or", "OR"],
      ["key", "key"],
      ["operator", "!~"],
      ["value", "'😀 <span>'"],
      ["group-close", ")"],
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

test.each([
  {
    name: "surround",
    before: { anchor: 10, focus: 2 },
    next: "a=(1 AND b=)2",
    edit(editor: HTMLElement) {
      editor.dispatchEvent(
        new KeyboardEvent("keydown", { bubbles: true, cancelable: true, key: ")" }),
      );
    },
  },
  {
    name: "typing",
    before: { anchor: 11, focus: 11 },
    next: "a=1 AND b=23",
    edit(editor: HTMLElement) {
      editor.dispatchEvent(
        new InputEvent("beforeinput", { bubbles: true, inputType: "insertText" }),
      );
      editor.textContent = "a=1 AND b=23";
      selectSource(editor, 12, 12);
      editor.dispatchEvent(new InputEvent("input", { bubbles: true, inputType: "insertText" }));
    },
  },
  {
    name: "paste",
    before: { anchor: 10, focus: 9 },
    next: "a=1 AND b32",
    edit(editor: HTMLElement) {
      editor.dispatchEvent(clipboardEvent("paste", "3").event);
    },
  },
  {
    name: "cut",
    before: { anchor: 10, focus: 9 },
    next: "a=1 AND b2",
    edit(editor: HTMLElement) {
      editor.dispatchEvent(clipboardEvent("cut").event);
    },
  },
])("QueryEditor undoes and redoes $name without source divergence", ({ before, next, edit }) => {
  const initial = "a=1 AND b=2";
  const { editor, query, onChange } = renderSelectionEditor(initial);

  selectSource(editor, before.anchor, before.focus);
  edit(editor);
  flush();
  const after = selectionOffsets(editor);
  // edit call changes it to next
  expect(query()).toBe(next);

  const undo = new KeyboardEvent("keydown", {
    bubbles: true,
    cancelable: true,
    key: "z",
    metaKey: true,
  });
  editor.dispatchEvent(undo);
  flush();
  // undo returns it back to initial
  expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
    initial,
    initial,
    before,
  ]);

  const redo = new InputEvent("beforeinput", {
    bubbles: true,
    cancelable: true,
    inputType: "historyRedo",
  });
  editor.dispatchEvent(redo);
  flush();
  // redo returns it back to next
  expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([next, next, after]);
  expect(onChange.mock.calls).toEqual([[next], [initial], [next]]);
});

test("QueryEditor resets history for external replacements and discards redo after a new edit", () => {
  const { editor, query, setQuery } = renderSelectionEditor("a=1");

  function paste(text: string) {
    selectSource(editor, 3, 3);
    editor.dispatchEvent(clipboardEvent("paste", text).event);
    flush();
  }
  function history(inputType: string) {
    editor.dispatchEvent(
      new InputEvent("beforeinput", { bubbles: true, cancelable: true, inputType }),
    );
    flush();
    expect(editor.textContent).toBe(query());
  }

  paste("2");
  expect(query()).toBe("a=12");

  history("historyUndo");
  expect(query()).toBe("a=1");

  paste("3");
  expect(query()).toBe("a=13");

  // paste vanished redo
  history("historyRedo");
  expect(query()).toBe("a=13");

  setQuery("external=4");
  flush();
  expect(query()).toBe("external=4");
  history("historyUndo");
  expect(query()).toBe("external=4");
});

test("QueryEditor hides the close overlay without a safe collapsed target", () => {
  const { editor, setQuery, unmount } = renderSelectionEditor("a=1 OR b=2");
  for (const [anchor, focus, visible] of [
    [1, 1, true],
    [4, 4, false],
    [8, 8, true],
    [7, 10, false],
  ] as const) {
    selectSource(editor, anchor, focus);
    document.dispatchEvent(new Event("selectionchange"));
    flush();

    expect(screen.queryAllByRole("button", { name: /Remove expression/ })).toHaveLength(
      Number(visible),
    );
  }

  selectSource(editor, 1, 1);
  document.dispatchEvent(new Event("selectionchange"));
  flush();
  editor.blur();
  flush();
  expect(screen.queryByRole("button", { name: /Remove expression/ })).not.toBeInTheDocument();

  editor.focus();
  selectSource(editor, 1, 1);
  document.dispatchEvent(new Event("selectionchange"));
  flush();
  setQuery("incomplete=");
  flush();
  expect(screen.queryByRole("button", { name: /Remove expression/ })).not.toBeInTheDocument();

  unmount();
  document.dispatchEvent(new Event("selectionchange"));
  flush();
  expect(screen.queryByRole("button", { name: /Remove expression/ })).not.toBeInTheDocument();
});

test.each([
  { source: "tenant=42 AND level=ERROR", offset: 2, next: "level=ERROR", caret: 0 },
  { source: "tenant=42 AND level=ERROR", offset: 16, next: "tenant=42", caret: 9 },
  { source: "a=1 OR b=2 AND c=3", offset: 8, next: "a=1 OR c=3", caret: 7 },
  { source: "a=1 AND (b=2 OR c=3)", offset: 10, next: "a=1 AND (c=3)", caret: 9 },
  { source: "a=1 AND (b=2 OR c=3)", offset: 8, next: "a=1", caret: 3 },
  {
    source: "[-15m, now] {tenant=42} level=ERROR",
    offset: 15,
    next: "[-15m, now] {} level=ERROR",
    caret: 13,
  },
  { source: "tenant=42", offset: 2, next: "", caret: 0 },
])(
  "QueryEditor removes the active node as one undoable edit: %j",
  ({ source, offset, next, caret }) => {
    for (const method of ["button", "shortcut"]) {
      const { editor, query, unmount } = renderSelectionEditor(source);
      selectSource(editor, offset, offset);
      document.dispatchEvent(new Event("selectionchange"));
      flush();

      // click close control
      const button = screen.getByRole("button", { name: /Remove expression/ });
      const previousHighlight = editor.querySelector("[data-selected-start]");
      const previousLabel = button.getAttribute("aria-label");
      if (method === "button") {
        button.click();
      } else {
        // default cmd + backspace must not be called,
        // it's important property of the editor
        expect(pushModBackspace(editor).defaultPrevented).toBe(true);
        editor.dispatchEvent(new KeyboardEvent("keyup", { bubbles: true, key: "Backspace" }));
      }
      flush();
      expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
        next,
        next,
        { anchor: caret, focus: caret },
      ]);

      // control is disposed
      expect(editor).toHaveFocus();
      expect(previousHighlight).not.toBeInTheDocument();
      expect(screen.queryByRole("button", { name: previousLabel! })).not.toBeInTheDocument();

      // undo
      editor.dispatchEvent(
        new KeyboardEvent("keydown", { bubbles: true, key: "z", metaKey: true }),
      );
      flush();
      expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
        source,
        source,
        { anchor: offset, focus: offset },
      ]);

      // redo
      editor.dispatchEvent(
        new InputEvent("beforeinput", {
          bubbles: true,
          cancelable: true,
          inputType: "historyRedo",
        }),
      );
      flush();
      expect([query(), editor.textContent, selectionOffsets(editor)]).toEqual([
        next,
        next,
        { anchor: caret, focus: caret },
      ]);

      // undo again
      editor.dispatchEvent(
        new InputEvent("beforeinput", {
          bubbles: true,
          cancelable: true,
          inputType: "historyUndo",
        }),
      );
      editor.dispatchEvent(
        new InputEvent("beforeinput", {
          bubbles: true,
          cancelable: true,
          inputType: "historyUndo",
        }),
      );
      flush();
      expect(query()).toBe(source);
      unmount();
    }
  },
);

function virtuallySelected(editor: HTMLElement) {
  return [...editor.querySelectorAll("[data-selected-start]")].map((node) => node.textContent);
}

test.each([
  { source: "value = 42", offset: 5, expected: "value = 42" },
  { source: "value = 42", offset: 7, expected: "value = 42" },
  { source: "value = 42", offset: 10, expected: "value = 42" },
  { source: "value =  42", offset: 8, expected: "value =  42" },
  { source: "value  =  42", offset: 6, expected: "value  =  42" },
  { source: "value  =  42", offset: 9, expected: "value  =  42" },
  { source: "(value=42 and t=22)", offset: 18, expected: "t=22" },
  { source: "(value=42 and t=22 )", offset: 19, expected: "(value=42 and t=22 )" },
  { source: "(value=42 and t=22 )", offset: 20, expected: "(value=42 and t=22 )" },
  { source: "( value=42 and t=22 )", offset: 1, expected: "( value=42 and t=22 )" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 2, expected: "a = 1" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 4, expected: "a = 1" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 6, expected: "a = 1" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 0, expected: "( a = 1 OR (a=1) )" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 17, expected: "( a = 1 OR (a=1) )" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 11, expected: "(a=1)" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 15, expected: "a=1" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 19, expected: "a=1" },
  { source: "( a = 1 OR (a=1) ) a=1", offset: 8, expected: null },
])(
  "QueryEditor selects roles and group delimiters consistently from caret positions without changing source: %j",
  ({ source, offset, expected }) => {
    const { editor, query, onChange } = renderSelectionEditor(source);
    selectSource(editor, offset, offset);
    document.dispatchEvent(new Event("selectionchange"));
    flush();

    expect(virtuallySelected(editor)).toEqual(expected === null ? [] : [expected]);
    expect(editor.textContent).toBe(source);
    expect(query()).toBe(source);
    expect(onChange).not.toHaveBeenCalled();
  },
);

test("QueryEditor follows collapsed caret targets, clears ranges, and invalidates replaced targets", () => {
  const source = "(a=1 OR b=2) a=1 ";
  const { editor, setQuery } = renderSelectionEditor(source);
  for (const [anchor, focus, expected] of [
    [1, 1, "(a=1 OR b=2)"],
    [8, 8, "b=2"],
    [0, 0, "(a=1 OR b=2)"],
    [5, 5, null],
    [4, 4, "a=1"],
    [13, 13, "a=1"],
    [16, 16, "a=1"],
    [1, 3, null],
  ] as const) {
    selectSource(editor, anchor, focus);
    document.dispatchEvent(new Event("selectionchange"));
    flush();

    expect(virtuallySelected(editor)).toEqual(expected === null ? [] : [expected]);
    expect(selectionOffsets(editor)).toEqual({ anchor, focus });
    expect(editor.textContent).toBe(source);
  }

  selectSource(editor, 2, 2);
  document.dispatchEvent(new Event("selectionchange"));
  editor.querySelector<HTMLElement>("[data-query-role='key']")!.click();
  expect(virtuallySelected(editor)).toEqual(["a=1"]);

  setQuery("new=2");
  flush();
  expect(virtuallySelected(editor)).toEqual(["new=2"]);

  editor.blur();
  document.dispatchEvent(new Event("selectionchange"));
  expect(virtuallySelected(editor)).toEqual([]);
});

test("QueryEditor targets the resulting caret rather than the clicked delimiter", () => {
  const { editor } = renderSelectionEditor("(a=1 OR b=2)");

  // click on the (, but still highlight the equation
  selectSource(editor, 2, 2);
  editor.querySelector<HTMLElement>("[data-query-role='group-open']")!.click();
  document.dispatchEvent(new Event("selectionchange"));
  expect(virtuallySelected(editor)).toEqual(["a=1"]);

  selectSource(editor, 8, 8);
  document.dispatchEvent(new Event("selectionchange"));
  expect(virtuallySelected(editor)).toEqual(["b=2"]);
});

test.each(["MacIntel", "Win32", "Linux x86_64"])(
  "QueryEditor removes once and blocks native deletion on %s",
  (platform) => {
    vi.spyOn(navigator, "userAgent", "get").mockReturnValue(platform);
    const source = "a=1 OR b=2 AND c=3";
    const { editor, query, onChange } = renderSelectionEditor(source);
    selectSource(editor, 8, 8);
    expect(pushModBackspace(editor).defaultPrevented).toBe(true);
    flush();
    expect([query(), editor.textContent, selectionOffsets(editor), onChange.mock.calls]).toEqual([
      "a=1 OR c=3",
      "a=1 OR c=3",
      { anchor: 7, focus: 7 },
      [["a=1 OR c=3"]],
    ]);

    editor.dispatchEvent(new KeyboardEvent("keyup", { bubbles: true, key: "Backspace" }));
    // it doesn't change the DOM, just confirms the normal backspace is not prevented,
    // that's why next undo skips it
    const plain = new InputEvent("beforeinput", {
      bubbles: true,
      cancelable: true,
      inputType: "deleteContentBackward",
    });
    editor.dispatchEvent(plain);
    expect(plain.defaultPrevented).toBe(false);

    editor.dispatchEvent(
      new InputEvent("beforeinput", { bubbles: true, cancelable: true, inputType: "historyUndo" }),
    );
    flush();
    expect(query()).toBe(source);
    vi.restoreAllMocks();
  },
);

test.each([4, 5, 6, 8])(
  "QueryEditor suppresses modified deletion without a target at %s",
  (offset) => {
    const source = "a=1 AND incomplete=";
    const { editor, query, onChange } = renderSelectionEditor(source);
    selectSource(editor, offset, offset);
    expect(pushModBackspace(editor).defaultPrevented).toBe(true);
    expect(query()).toBe(source);
    expect(onChange).not.toHaveBeenCalled();
  },
);
