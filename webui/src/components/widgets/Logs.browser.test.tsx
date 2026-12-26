import { render } from "@solidjs/testing-library";
import { createSignal, flush } from "solid-js";
import { expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import type { LogEntry } from "@/client/query";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import "@/App.css";
import Logs from "./Logs";

vi.mock("@/client/query", async (original) => ({
  ...(await original<typeof import("@/client/query")>()),
  queryLogs: vi.fn(),
}));

const lines: LogEntry[] = [
  { _time: "2026-12-12T14:07:06Z", _msg: "first" },
  { _time: "2026-12-12T14:07:05Z", _msg: "second" },
  { _time: "2026-12-11T23:59:59Z", _msg: "third" },
];

function selectedMessages() {
  return Array.from(document.querySelectorAll('tr[aria-selected="true"]')).map(
    (row) => row.lastElementChild?.textContent,
  );
}

test.each(["j", "k"])(
  "mouse movement and keyboard navigation replace each other's selection",
  async (firstKey) => {
    render(() => (
      <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
        <Logs lines={lines} pending={false} error="" />
      </HotkeysProvider>
    ));
    flush();
    const first = page.getByRole("button", { name: "Attributes for log 1", exact: true });
    const second = page.getByRole("button", { name: "Attributes for log 2", exact: true });
    const third = page.getByRole("button", { name: "Attributes for log 3", exact: true });

    expect(selectedMessages()).toEqual([]);
    await userEvent.keyboard(firstKey);
    expect(selectedMessages()).toEqual(["_msg=first"]);

    await first.hover();
    expect(selectedMessages()).toEqual(["_msg=first"]);

    await userEvent.keyboard("j");
    expect(selectedMessages()).toEqual(["_msg=second"]);

    await first.hover({ position: { x: 2, y: 2 } });
    expect(selectedMessages()).toEqual(["_msg=first"]);

    await userEvent.keyboard("j");
    expect(selectedMessages()).toEqual(["_msg=second"]);

    await userEvent.keyboard("jj");
    expect(selectedMessages()).toEqual(["_msg=third"]);
    await userEvent.keyboard("kkk");
    expect(selectedMessages()).toEqual(["_msg=first"]);

    await third.hover();
    expect(selectedMessages()).toEqual(["_msg=third"]);

    await userEvent.keyboard("k");
    expect(selectedMessages()).toEqual(["_msg=second"]);

    await second.hover();
    await first.hover();
    expect(selectedMessages()).toEqual(["_msg=first"]);

    await first.click();
    const firstRow = document.querySelector<HTMLTableRowElement>('[data-navigation-index="0"]')!;
    await second.hover();
    expect(selectedMessages()).toEqual(["_msg=second"]);
    expect(firstRow.dataset.expanded).toBe("true");

    await first.click();
    await userEvent.keyboard("o");
    expect(firstRow.dataset.expanded).toBe("true");
    await userEvent.keyboard("o");
    expect(firstRow.dataset.expanded).toBe("false");

    await page.getByRole("status").hover();
    expect(selectedMessages()).toEqual([]);
    await userEvent.keyboard("o");
    expect(firstRow.dataset.expanded).toBe("false");
  },
);

test("logs reset selection on new results and ignore empty or pending results", async () => {
  const [results, setResults] = createSignal(lines);
  const [pending, setPending] = createSignal(false);
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <Logs lines={results()} pending={pending()} error="" />
    </HotkeysProvider>
  ));
  flush();

  await userEvent.keyboard("jj");
  expect(selectedMessages()).toEqual(["_msg=second"]);

  setResults([{ _msg: "replacement" }]);
  flush();
  expect(selectedMessages()).toEqual([]);
  await userEvent.keyboard("k");
  expect(selectedMessages()).toEqual(["_msg=replacement"]);

  setPending(true);
  flush();
  await userEvent.keyboard("jk");
  expect(selectedMessages()).toEqual([]);

  setResults([]);
  setPending(false);
  flush();
  await userEvent.keyboard("jk");
  expect(selectedMessages()).toEqual([]);

  setResults(lines);
  flush();
  await userEvent.keyboard("j");
  expect(selectedMessages()).toEqual(["_msg=first"]);
});
