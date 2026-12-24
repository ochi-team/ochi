import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import LogAttributes from "./LogAttributes";

test.each([
  { value: "hello\nworld", expected: "hello\nworld" },
  { value: "", expected: "" },
  { value: 0, expected: "0" },
  { value: false, expected: "false" },
])("copies attribute value $expected", async ({ value, expected }) => {
  const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue();
  render(() => <LogAttributes entry={{ message: value }} />);
  flush();

  await page.getByRole("button", { name: "Copy message value" }).click();
  expect(writeText.mock.calls).toEqual([[expected]]);

  await userEvent.keyboard("{Enter}");
  expect(writeText.mock.calls).toEqual([[expected], [expected]]);
});
