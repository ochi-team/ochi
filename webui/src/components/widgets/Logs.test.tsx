import { render as renderComponent, screen, within } from "@solidjs/testing-library";
import type { JSX } from "@solidjs/web";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { flush } from "solid-js";
import { expect, test } from "vitest";
import Logs from "./Logs";

function render(ui: () => JSX.Element) {
  return renderComponent(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      {ui()}
    </HotkeysProvider>
  ));
}

test("logs group UTC dates and show time, severity and full payload", () => {
  render(() => (
    <Logs
      pending={false}
      error=""
      lines={[
        {
          _time: "2026-12-12T14:07:06.482Z",
          level: "info",
          _msg: "request completed",
          status: "200",
        },
        { _time: "2026-12-12T14:07:05Z", severity: "ERROR", _msg: "upstream timeout" },
        { _time: "2026-12-11T23:59:59.999Z", _msg: "checkpoint saved" },
      ]}
    />
  ));
  flush();
  const table = screen.getByRole("table", { name: "Log entries" });
  const groups = within(table).getAllByRole("rowgroup").slice(1);
  expect(groups.map((group) => within(group).getByRole("rowheader").textContent)).toEqual([
    "12 Dec 2026",
    "11 Dec 2026",
  ]);
  expect(
    groups.map((group) =>
      within(group)
        .getAllByRole("cell")
        .map((cell) => cell.textContent),
    ),
  ).toEqual([
    [
      "14:07:06.482",
      "INFO",
      "_msg=request completed status=200",
      "14:07:05.000",
      "ERROR",
      "_msg=upstream timeout",
    ],
    ["23:59:59.999", "", "_msg=checkpoint saved"],
  ]);
});

test.each([
  { pending: false, elapsedMs: undefined, status: "Results 0 logs" },
  { pending: false, elapsedMs: 0, status: "Results 0 logs Completed 0 ms" },
  { pending: false, elapsedMs: 42, status: "Results 0 logs Completed 42 ms" },
  { pending: true, elapsedMs: 42, status: "Running" },
])("logs state: $status", ({ pending, elapsedMs, status }) => {
  render(() => <Logs lines={[]} pending={pending} error="" elapsedMs={elapsedMs} />);
  flush();

  expect(screen.getByRole("status").textContent?.trim()).toBe(status);
});

test("logs retain unknown timestamps and render data as text", () => {
  render(() => (
    <Logs
      pending={false}
      error="Request failed"
      lines={[
        {
          _time: "invalid",
          level: "CUSTOM LEVEL",
          _msg: "<script>alert(1)</script>",
          data: "ok",
        },
        { _msg: "no timestamp", count: 0, success: false },
        { count: 0, success: false },
        { _msg: "", level: "info", data: "ok" },
      ]}
    />
  ));
  flush();
  expect(screen.getByRole("alert").textContent).toBe("Request failed");
  expect(screen.getByRole("rowheader").textContent).toBe("");
  expect(screen.getAllByRole("cell").map((cell) => cell.textContent)).toEqual([
    "invalid",
    "CUSTOM LEVEL",
    "_msg=<script>alert(1)</script> data=ok",
    "",
    "",
    "_msg=no timestamp count=0 success=false",
    "",
    "",
    "count=0 success=false",
    "",
    "INFO",
    "_msg= data=ok",
  ]);
  expect(document.querySelector("script")).toBeNull();
});
