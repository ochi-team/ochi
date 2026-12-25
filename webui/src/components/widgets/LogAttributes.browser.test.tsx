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
});

test("copies the hovered or focused attribute with Enter or the copy hotkey", async () => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <LogAttributes entry={{ message: "hello", other: "untouched" }} />
      <LogAttributes entry={{ second: "another log" }} />
    </HotkeysProvider>
  ));
  flush();

  await page.getByText("another log", { exact: true }).hover();
  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["another log"]]);
  writeText.mockClear();

  const copyButton = page.getByRole("button", { name: "Copy message value" });
  const copyIcon = copyButton.element().querySelector("use")!;
  await expect.element(copyIcon).toHaveAttribute("href", "/icons.svg#copy");

  await copyButton.click();
  await expect.element(copyIcon).toHaveAttribute("href", "/icons.svg#check");

  await userEvent.keyboard("{Enter}");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"]]);

  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"], ["hello"]]);

  const otherRow = attributeRow("other");
  const messageRow = attributeRow("message");

  await page.getByText("untouched", { exact: true }).hover();
  await expect.element(otherRow).toHaveAttribute("data-selected", "true");
  await expect.element(messageRow).toHaveAttribute("data-selected", "false");

  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"], ["hello"], ["untouched"]]);

  await page.getByText("hello", { exact: true }).hover();
  await userEvent.keyboard("y");
  expect(writeText.mock.calls).toEqual([["hello"], ["hello"], ["hello"], ["untouched"], ["hello"]]);

  await page.getByRole("button", { name: "Include other", exact: true }).click();
  await userEvent.keyboard("y");
  expect(writeText.mock.calls.at(-1)).toEqual(["untouched"]);
});

test("filters the hovered or focused attribute with F and D", async () => {
  const onFilter = vi.fn();
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <LogAttributes entry={{ message: "hello", count: 0 }} onFilter={onFilter} />
      <LogAttributes entry={{ second: false }} onFilter={onFilter} />
      <input aria-label="Query" />
    </HotkeysProvider>
  ));
  flush();

  // no attr selected
  await userEvent.keyboard("fd");
  expect(onFilter.mock.calls).toEqual([]);

  await page.getByText("hello", { exact: true }).hover();
  await userEvent.keyboard("fd");
  expect(onFilter.mock.calls).toEqual([
    ["message", "hello", false],
    ["message", "hello", true],
  ]);
  onFilter.mockClear();

  await page.getByText("false", { exact: true }).hover();
  await userEvent.keyboard("df");
  expect(onFilter.mock.calls).toEqual([
    ["second", false, true],
    ["second", false, false],
  ]);
  onFilter.mockClear();
});

function attributeRow(key: string) {
  return page.getByText(key, { exact: true }).element().closest<HTMLElement>("[data-selected]")!;
}
