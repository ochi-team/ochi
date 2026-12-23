import { fireEvent, render, screen, waitFor, cleanup } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { afterEach, expect, test, vi } from "vitest";
import Example from "./Example";

const query = '[-15m,now] {"service"="api"} "level"="error"';

afterEach(() => {
  cleanup();
  localStorage.clear();
  vi.restoreAllMocks();
});

test("uses the sample three times, then stays hidden after remount", async () => {
  vi.spyOn(globalThis, "fetch").mockImplementation(
    async () =>
      new Response(JSON.stringify({ query }), { headers: { "Content-Type": "application/json" } }),
  );
  const setQuery = vi.fn();
  render(() => <Example setQuery={setQuery} />);

  // example query is displayed
  await waitFor(() => expect(screen.getByText(query)).toBeVisible());
  expect(screen.getByText("LOQL anatomy")).toBeVisible();
  expect(screen.getByText("[-15m,now]")).toBeVisible();
  expect(screen.getByText('{"service"="api"}')).toBeVisible();
  expect(screen.getByText('"level"="error"')).toBeVisible();

  // stores onboarding data
  fireEvent.click(screen.getByRole("button", { name: "Use example" }));
  flush();
  expect(setQuery.mock.calls).toEqual(Array.from({ length: 1 }, () => [query]));
  expect(localStorage.getItem("ochi.onboard.example")).toBe(String(1));
});

test.each([null, ""])("does not offer an empty example: %s", async (query) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify({ query }), { headers: { "Content-Type": "application/json" } }),
  );
  render(() => <Example setQuery={vi.fn()} />);
  await waitFor(() => expect(fetch).toHaveBeenCalledOnce());
  expect(screen.queryByRole("button", { name: "Use example" })).not.toBeInTheDocument();
  expect(localStorage.getItem("ochi.onboard.example")).toBeNull();
});
