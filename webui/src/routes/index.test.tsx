import { fireEvent, render, screen } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { expect, test } from "vitest";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import Home from "./index";

// Home must pass editor changes back unchanged.
// Changing the value after deletion makes the editor treat the value as an external replacement
// and clear undo history. QueryEditor tests alone do not cover this parent callback.
test.each([
  { source: "[-5m, now] val=42", next: "[-5m, now] " },
  { source: "[-5m, now] (val=42 and t=11)", next: "[-5m, now] (t=11)" },
])("Home preserves structural deletion history: $source", ({ source, next }) => {
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <Home />
    </HotkeysProvider>
  ));
  flush();
  const editor = screen.getByRole("textbox", { name: "LOQL query" });
  editor.focus();
  editor.textContent = source;
  fireEvent.input(editor);
  flush();

  const key = [...editor.querySelectorAll("[data-query-role='key']")].find(
    (node) => node.textContent === "val",
  )!;
  document.getSelection()!.collapse(key.firstChild!, 1);
  document.dispatchEvent(new Event("selectionchange"));
  flush();
  fireEvent.click(screen.getByRole("button", { name: "Remove expression val=42" }));
  flush();

  fireEvent.keyDown(editor, { key: "z", metaKey: true });
  flush();
  expect(editor.textContent).toBe(source);
  fireEvent.keyDown(editor, { key: "z", metaKey: true, shiftKey: true });
  flush();
  expect(editor.textContent).toBe(next);
});
