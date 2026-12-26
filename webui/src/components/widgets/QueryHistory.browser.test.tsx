import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { afterEach, expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";

import "@/App.css";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import QueryHistory from "./QueryHistory";

afterEach(() => vi.restoreAllMocks());

function renderHistory(count = 3) {
  const setQuery = vi.fn();
  const history = Array.from({ length: count }, (_, index) => `query ${index}`);
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <HotkeysProvider scope="query">
        <QueryHistory history={history} setQuery={setQuery} input={undefined} />
      </HotkeysProvider>
    </HotkeysProvider>
  ));
  flush();
  return setQuery;
}

function selectedQueries() {
  return Array.from(document.querySelectorAll('[role="option"][aria-selected="true"]')).map(
    (option) => option.textContent,
  );
}

test("history mouse movement overrides keyboard selection within the same option", async () => {
  const setQuery = renderHistory();
  await userEvent.keyboard("h");
  expect(selectedQueries()).toEqual(["query 0"]);

  const first = page.getByRole("option", { name: "query 0", exact: true });
  const third = page.getByRole("option", { name: "query 2", exact: true });

  await first.hover();
  await userEvent.keyboard("j");
  expect(selectedQueries()).toEqual(["query 1"]);

  await first.hover({ position: { x: 2, y: 2 } });
  expect(selectedQueries()).toEqual(["query 0"]);

  await third.hover();
  await userEvent.keyboard("k");
  expect(selectedQueries()).toEqual(["query 1"]);

  await third.hover({ position: { x: 2, y: 2 } });
  expect(selectedQueries()).toEqual(["query 2"]);

  const summary = page.getByText("History", { exact: false });
  await summary.hover();
  expect(selectedQueries()).toEqual([]);

  await userEvent.keyboard("k");
  expect(selectedQueries()).toEqual(["query 1"]);

  await third.hover();
  expect(selectedQueries()).toEqual(["query 2"]);
  await summary.hover();
  expect(selectedQueries()).toEqual([]);

  // Pointer leave cleared selection. Enter does nothing, so the popup stays open.
  await userEvent.keyboard("{Enter}");
  expect(setQuery.mock.calls).toEqual([]);

  // The popup is still open. Move up from the remembered position, query 2.
  await userEvent.keyboard("k");
  expect(selectedQueries()).toEqual(["query 1"]);

  // Enter chooses the active query and closes the popup.
  await userEvent.keyboard("{Enter}");
  expect(setQuery.mock.calls).toEqual([["query 1"]]);

  await userEvent.keyboard("h");
  expect(selectedQueries()).toEqual(["query 0"]);
});

test("history keyboard navigation keeps the selected option visible", async () => {
  renderHistory(30);

  await userEvent.keyboard("h");
  expect(selectedQueries()).toEqual(["query 0"]);

  await userEvent.keyboard("j".repeat(29));
  expect(selectedQueries()).toEqual(["query 29"]);

  await userEvent.keyboard("k".repeat(29));
  expect(selectedQueries()).toEqual(["query 0"]);
});
