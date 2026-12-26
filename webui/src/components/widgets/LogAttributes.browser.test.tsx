import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import type { LogEntry } from "@/client/query";
import type { AttributeFilterHandler } from "./LogAttributes";
import Logs from "./Logs";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

async function renderAttributes(entries: LogEntry[], onFilter?: AttributeFilterHandler) {
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <button>Outside</button>
      <Logs lines={entries} pending={false} error="" onFilter={onFilter} />
    </HotkeysProvider>
  ));
  flush();

  for (const index of entries.keys()) {
    await page
      .getByRole("button", { name: `Attributes for log ${index + 1}`, exact: true })
      .click();
  }
  await page.getByRole("button", { name: "Outside", exact: true }).click();
}

test.each([
  { value: "hello\nworld", expected: "hello\nworld" },
  { value: "", expected: "" },
  { value: 0, expected: "0" },
  { value: false, expected: "false" },
])("copies attribute value $expected", async ({ value, expected }) => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  await renderAttributes([{ message: value }]);

  await page.getByRole("button", { name: "Copy message value" }).click();
  expect(writeText.mock.calls).toEqual([[expected]]);
});

test("copies the hovered or focused attribute with Enter or the copy hotkey", async () => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  await renderAttributes([{ message: "hello", other: "untouched" }, { second: "another log" }]);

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
  await renderAttributes([{ message: "hello", count: 0 }, { second: false }], onFilter);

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

test("attribute shortcuts have one target across focused and hovered logs", async () => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  const onFilter = vi.fn();
  await renderAttributes([{ first: "alpha" }, { second: "beta" }], onFilter);

  // the latest attribute hover or focus event selects the target
  await page.getByRole("button", { name: "Exclude first", exact: true }).click();
  onFilter.mockClear();
  await userEvent.keyboard("{Shift>}{Tab}{/Shift}");
  await expect
    .element(page.getByRole("button", { name: "Include first", exact: true }))
    .toHaveFocus();
  await page.getByText("beta", { exact: true }).hover();
  await userEvent.keyboard("fdy");
  expect(onFilter.mock.calls).toEqual([
    ["second", "beta", false],
    ["second", "beta", true],
  ]);
  expect(writeText.mock.calls).toEqual([["beta"]]);
  await expect.element(attributeRow("first")).toHaveAttribute("data-selected", "false");
  await expect.element(attributeRow("second")).toHaveAttribute("data-selected", "true");
  onFilter.mockClear();
  writeText.mockClear();

  await userEvent.keyboard("{Tab}");
  await expect
    .element(page.getByRole("button", { name: "Exclude first", exact: true }))
    .toHaveFocus();
  await userEvent.keyboard("fdy");
  expect(onFilter.mock.calls).toEqual([
    ["first", "alpha", false],
    ["first", "alpha", true],
  ]);
  expect(writeText.mock.calls).toEqual([["alpha"]]);
  await expect.element(attributeRow("first")).toHaveAttribute("data-selected", "true");
  await expect.element(attributeRow("second")).toHaveAttribute("data-selected", "false");
  onFilter.mockClear();
  writeText.mockClear();

    // outside clears focus on any inner attr
  await page.getByRole("button", { name: "Outside", exact: true }).hover();
  await userEvent.keyboard("fdy");
  expect(onFilter.mock.calls).toEqual([]);
  expect(writeText.mock.calls).toEqual([]);
  await expect.element(attributeRow("first")).toHaveAttribute("data-selected", "false");
  await expect.element(attributeRow("second")).toHaveAttribute("data-selected", "false");
});

function attributeRow(key: string) {
  return page.getByText(key, { exact: true }).element().closest<HTMLElement>("[data-selected]")!;
}
