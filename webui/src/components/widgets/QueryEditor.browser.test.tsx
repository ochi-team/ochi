import { render } from "@solidjs/testing-library";
import { createSignal, flush, untrack } from "solid-js";
import { expect, test } from "vitest";
import { page, userEvent } from "vitest/browser";

import "@/App.css";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import QueryEditor from "./QueryEditor";

function renderBrowserEditor(source: string) {
  const [query, setQuery] = createSignal(source);
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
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

test("QueryEditor highlight stays 24px tall without moving the editor or source text", async () => {
  const editor = renderBrowserEditor(" value=42 ");
  await document.fonts.ready;
  const before = editor.getBoundingClientRect().toJSON();
  const keyBefore = editor
    .querySelector("[data-query-role='key']")!
    .getBoundingClientRect()
    .toJSON();
  await userEvent.keyboard("{End}{ArrowLeft}");
  await expect
    .poll(() => editor.querySelector("[data-selected-start]")?.textContent)
    .toBe("value=42");
  expect(editor.getBoundingClientRect().toJSON()).toEqual(before);
  expect(editor.querySelector("[data-query-role='key']")!.getBoundingClientRect().toJSON()).toEqual(
    keyBefore,
  );
  expect(editor.querySelector("[data-selected-start]")!.getBoundingClientRect().height).toBe(24);
});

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
