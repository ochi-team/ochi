import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import Home from "./index";

test.each([
  { source: "", key: "status", value: 0, expected: 'status="0"' },
  {
    source: "[-5m, now] {}",
    key: "success",
    value: false,
    expected: '[-5m, now] {} success="false"',
  },
  {
    source: "{service=api} level=info",
    key: "message",
    value: "",
    expected: '{service=api} level=info AND message=""',
  },
  {
    source: "[-5m, now] {service=api} a=1 OR b=2 | count",
    key: "message",
    value: 'a"b\\c',
    expected: '[-5m, now] {service=api} (a=1 OR b=2) AND message="a\\"b\\\\c" | count',
  },
  { source: "{}", key: "odd key", value: "line value", expected: '{} "odd key"="line value"' },
])(
  "attribute actions edit the current query: $source",
  async ({ source, key, value, expected }) => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async (url) => {
      if (String(url).endsWith("/example")) {
        return new Response(JSON.stringify({ query: null }));
      }
      return new Response(JSON.stringify({ lines: [{ [key]: value }] }));
    });
    render(() => (
      <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
        <Home />
      </HotkeysProvider>
    ));
    flush();
    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.fill("{}");
    await page.getByRole("button", { name: /^Run/ }).click();
    await page.getByRole("button", { name: "Attributes for log 1" }).click();
    await editor.fill(source);

    // include filter
    const include = page.getByRole("button", { name: `Include ${key}`, exact: true });
    await include.click();
    expect(editor.element().textContent).toBe(expected);
    await include.click();
    expect(editor.element().textContent).not.toContain('="');

    // exclude filter
    await editor.fill(source);
    const exclude = page.getByRole("button", { name: `Exclude ${key}`, exact: true });
    (exclude.element() as HTMLButtonElement).focus();
    await userEvent.keyboard("{Enter}");
    const operator = expected.lastIndexOf("=");
    expect(editor.element().textContent).toBe(
      expected.slice(0, operator) + "!=" + expected.slice(operator + 1),
    );
    (exclude.element() as HTMLButtonElement).focus();
    await userEvent.keyboard("{Enter}");
    expect(editor.element().textContent).not.toContain("!=");

    // remove equation using toggle
    await editor.fill(expected);
    expect(editor.element().textContent).toBe(expected);
    await include.click();
    expect(editor.element().textContent).not.toContain('="');

    // remove unequation using toggle
    await editor.fill(expected);
    await exclude.click();
    expect(editor.element().textContent).toBe(
      expected.slice(0, operator) + "!=" + expected.slice(operator + 1),
    );
    await editor.fill(source);
    expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith("/query"))).toHaveLength(1);
  },
);
