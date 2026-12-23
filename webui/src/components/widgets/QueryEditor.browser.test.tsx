import { render } from "@solidjs/testing-library";
import { createSignal, flush, untrack } from "solid-js";
import { expect, test } from "vitest";
import { page, userEvent } from "vitest/browser";

import "@/App.css";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { textPosition } from "@/tests/editor";

import QueryEditor from "./QueryEditor";

function renderBrowserEditor(source: string) {
  const [query, setQuery] = createSignal(source);
  render(() => (
    <HotkeysProvider scope="query" appHotkeys={appHotkeys}>
      <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
    </HotkeysProvider>
  ));
  flush();
  const editor = page.getByRole("textbox", { name: "LOQL query" }).element() as HTMLElement;
  editor.focus();
  document.getSelection()!.collapse(editor, 0);
  document.dispatchEvent(new Event("selectionchange"));
  return editor;
}

test.each(["input", "button"])(
  "QueryEditor releases focus to outside %s",
  async (target) => {
    const [query, setQuery] = createSignal("value=42");
    render(() => (
      <HotkeysProvider scope="query" appHotkeys={appHotkeys}>
        <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
        <input aria-label="Other input" />
        <button type="button">Other button</button>
        <p>Copyable</p>
      </HotkeysProvider>
    ));

    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.click();
    await userEvent.keyboard("{Home}{ArrowRight}");
    await expect
      .poll(() => editor.element().querySelector("[data-query-selection]")?.textContent)
      .toBe("value=42");

    switch (target) {
      case "input":
        const input = page.getByRole("textbox", { name: "Other input" });
        await input.click();
        await expect.element(input).toHaveFocus();
        await userEvent.keyboard("copied");
        await expect.element(input).toHaveValue("copied");

        break;

      case "button":
        const button = page.getByRole("button", { name: "Other button" });
        await button.click();
        await expect.element(button).toHaveFocus();

        break;
    }

    await expect.element(editor).not.toHaveFocus();
    expect(editor.element().querySelector("[data-query-selection]")).toBeNull();
  },
);

test("QueryEditor highlight stays 24px tall without moving the editor or source text", async () => {
  const editor = renderBrowserEditor(" value=42 ");
  await document.fonts.ready;
  const before = editor.getBoundingClientRect().toJSON();
  const keyBounds = () => {
    const source = editor.textContent!;
    const start = textPosition(editor, source.indexOf("value"));
    const end = textPosition(editor, source.indexOf("value") + "value".length);
    const range = document.createRange();
    range.setStart(start.node, start.offset);
    range.setEnd(end.node, end.offset);
    return range.getBoundingClientRect().toJSON();
  };
  const keyBefore = keyBounds();
  await userEvent.keyboard("{End}{ArrowLeft}");
  await expect
    .poll(() => editor.querySelector("[data-query-selection]")?.textContent)
    .toBe("value=42");
  expect(editor.getBoundingClientRect().toJSON()).toEqual(before);
  expect(keyBounds()).toEqual(keyBefore);
  expect(editor.querySelector("[data-query-selection]")!.getBoundingClientRect().height).toBe(24);
});

test.each([
  { key: "Backspace", quote: '"', position: "{End}{ArrowLeft}" },
  { key: "Delete", quote: '"', position: "{Home}{ArrowRight}{ArrowRight}{ArrowRight}" },
  { key: "Backspace", quote: "'", position: "{End}{ArrowLeft}" },
  { key: "Delete", quote: "'", position: "{Home}{ArrowRight}{ArrowRight}{ArrowRight}" },
])(
  "QueryEditor keeps normal deletion next to an escaped $quote with $key",
  async ({ key, quote, position }) => {
    const initial = "a=" + quote + "\\" + quote + quote;
    const [query, setQuery] = createSignal(initial);
    render(() => (
      <HotkeysProvider scope="query" appHotkeys={appHotkeys}>
        <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
      </HotkeysProvider>
    ));
    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.click();
    await userEvent.keyboard(position);
    await userEvent.keyboard(`{${key}}{${key}}`);

    const expected = "a=" + quote + quote;
    expect([untrack(query), editor.element().textContent]).toEqual([expected, expected]);
  },
);

test.each([
  {
    initial: "(df = 11 ()",
    anchor: 10,
    focus: 10,
    backspace: "(df = 11 )",
    forwardDelete: "(df = 11 (",
  },
  { initial: "{()", anchor: 2, focus: 2, backspace: "{)", forwardDelete: "{(" },
  { initial: "'()", anchor: 2, focus: 2, backspace: "')", forwardDelete: "'(" },
  { initial: ")(()", anchor: 3, focus: 3, backspace: ")()", forwardDelete: ")((" },
  { initial: "({)}()", anchor: 5, focus: 5, backspace: "({)})", forwardDelete: "({)}(" },
  { initial: "(x)", anchor: 1, focus: 1, backspace: "x)", forwardDelete: "()" },
  { initial: "(}", anchor: 1, focus: 1, backspace: "}", forwardDelete: "(" },
  { initial: "()", anchor: 0, focus: 2, backspace: "", forwardDelete: "" },
  { initial: "()", anchor: 0, focus: 0, backspace: "()", forwardDelete: ")" },
  { initial: "()", anchor: 2, focus: 2, backspace: "(", forwardDelete: "()" },
])(
  "QueryEditor keeps normal deletion for %j",
  async ({ initial, anchor, focus, backspace, forwardDelete }) => {
    for (const { key, expected } of [
      { key: "Backspace", expected: backspace },
      { key: "Delete", expected: forwardDelete },
    ]) {
      const [query, setQuery] = createSignal(initial);
      const { unmount } = render(() => (
        <HotkeysProvider scope="query" appHotkeys={appHotkeys}>
          <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
        </HotkeysProvider>
      ));
      const editor = page.getByRole("textbox", { name: "LOQL query" });
      await editor.click();
      await userEvent.keyboard("{Home}" + "{ArrowRight}".repeat(anchor));
      await userEvent.keyboard("{Shift>}" + "{ArrowRight}".repeat(focus - anchor) + "{/Shift}");
      await userEvent.keyboard(`{${key}}`);

      expect([untrack(query), editor.element().textContent]).toEqual([expected, expected]);
      unmount();
    }
  },
);

test.each([
  { source: "[-5m, now] {}", key: "}", expectedPairing: true },
  { source: "({a=1})", key: ")", expectedPairing: true },
  { source: 'a=""', key: '"', expectedPairing: true },
  { source: "a='x'", key: "'", expectedPairing: true },
  { source: 'a="x\\\"y"', key: '"', expectedPairing: true },
  { source: "{}", key: "}", expectedPairing: true },
  { source: "{}", key: ")", expectedPairing: false },
  { source: 'a="x', key: '"', expectedPairing: false },
  { source: "{}}", key: "}", expectedPairing: false },
  { source: "({)}", key: "}", expectedPairing: false },
  { source: "[) {}", key: "}", expectedPairing: false },
  { source: 'a="{}', key: "}", expectedPairing: false },
])(
  "QueryEditor types $key before the last character in $source",
  async ({ source, key, expectedPairing }) => {
    const [query, setQuery] = createSignal(source);
    render(() => (
      <HotkeysProvider scope="query" appHotkeys={appHotkeys}>
        <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
      </HotkeysProvider>
    ));
    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.click();
    await userEvent.keyboard("{End}{ArrowLeft}");
    await userEvent.keyboard(key);

    const selection = document.getSelection()!;
    const range = document.createRange();
    range.selectNodeContents(editor.element());
    range.setEnd(selection.focusNode!, selection.focusOffset);

    const expected =
      source.slice(0, source.length - 1) +
      (expectedPairing ? "" : key) +
      source.slice(source.length - 1);
    expect({
      query: untrack(query),
      text: editor.element().textContent,
      caret: range.toString().length,
      collapsed: selection.isCollapsed,
    }).toEqual({
      query: expected,
      text: expected,
      caret: source.length,
      collapsed: true,
    });
  },
);

test.each(["{Enter}", "{Shift>}{Enter}{/Shift}"])(
  "QueryEditor ignores native line-break input: %s",
  async (keys) => {
    const [query, setQuery] = createSignal("tenant=42");
    render(() => (
      <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
        <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
      </HotkeysProvider>
    ));
    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.click();
    await userEvent.keyboard("{End}{ArrowLeft}");
    await userEvent.keyboard(keys);

    expect(untrack(query)).toBe("tenant=42");
    expect(editor.element().textContent).toBe("tenant=42");

    await userEvent.keyboard("x");
    expect(untrack(query)).toBe("tenant=4x2");
    expect(editor.element().textContent).toBe("tenant=4x2");
  },
);
