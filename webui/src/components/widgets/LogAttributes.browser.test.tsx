import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import LogAttributes from "./LogAttributes";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

test.each([
  { value: "hello\nworld", expected: "hello\nworld" },
  { value: "", expected: "" },
  { value: 0, expected: "0" },
  { value: false, expected: "false" },
])("copies attribute value $expected", async ({ value, expected }) => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <LogAttributes entry={{ message: value }} />
    </HotkeysProvider>
  ));
  flush();

  await page.getByRole("button", { name: "Copy message value" }).click();
  expect(writeText.mock.calls).toEqual([[expected]]);

  await expect
    .element(page.getByRole("status", { name: "Copy message value status" }))
    .toHaveTextContent("Copied");
});

test("copies the focused attribute with Enter or the copy hotkey", async () => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <LogAttributes entry={{ message: "hello", other: "untouched" }} />
    </HotkeysProvider>
  ));
  flush();

  await page.getByRole("button", { name: "Copy message value" }).click();
  await userEvent.keyboard("{Enter}");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"]]);

  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"], ["hello"]]);

  await page.getByRole("button", { name: "Include other", exact: true }).click();
  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"], ["hello"], ["untouched"]]);
});
