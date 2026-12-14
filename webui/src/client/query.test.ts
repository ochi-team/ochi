import { afterEach, expect, test, vi } from "vitest";

import { queryLogs, QuerySyntaxError } from "./query";

afterEach(() => {
  vi.restoreAllMocks();
});

test.each([
  () => new Response("<!DOCTYPE html><pre>Cannot POST /query</pre>", { status: 404 }),
  () => new Response("private server details", { status: 500 }),
  () => new Response("unavailable", { status: 503 }),
  () => {
    throw new TypeError("Unexpected error");
  },
])("unexpected failures expose only a safe message (case %#)", async (failure) => {
  vi.spyOn(globalThis, "fetch").mockImplementation(async () => failure());
  vi.spyOn(console, "error").mockImplementation(() => {});

  await expect(queryLogs({ query: "{}" })).rejects.toThrow("Unexpected error");
});

test.each([
  { lines: [] },
  { lines: [{ nested: [null, true, 1.5, { message: "hello" }] }] },
  { lines: [{ _time: "2026-12-12T14:07:06.482Z", level: "INFO", _msg: "request completed" }] },
])("query returns server log lines (case %#)", async ({ lines }) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify({ lines }), { headers: { "Content-Type": "application/json" } }),
  );
  await expect(queryLogs({ query: "[-5m, now]" })).resolves.toEqual({ lines });
});

test.each([null, {}, { lines: {} }])("query rejects an invalid response: %j", async (body) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify(body), { headers: { "Content-Type": "application/json" } }),
  );
  await expect(queryLogs({ query: "{}" })).rejects.toThrow("Invalid query response");
});

test.each([
  { locs: [{ line: 1, col: 37, msg: "Expected a value" }] },
  {
    locs: [
      { line: 1, col: 4, msg: "Expected a comma" },
      { line: 2, col: 1, msg: "Expected a selector" },
    ],
  },
])("query preserves syntax diagnostics: %j", async ({ locs }) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify({ code: "QUERY_SYNTAX", meta: { locs } }), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    }),
  );
  vi.spyOn(console, "error").mockImplementation(() => {});
  await expect(queryLogs({ query: "{}" })).rejects.toEqual(new QuerySyntaxError(locs));
});

test.each([
  null,
  { code: "QUERY_SYNTAX" },
  { code: "QUERY_SYNTAX", meta: { locs: [] } },
  { code: "QUERY_SYNTAX", meta: { locs: [{ line: 0, col: 1, msg: "bad" }] } },
  { code: "QUERY_SYNTAX", meta: { locs: [{ line: 1, col: "1", msg: "bad" }] } },
  { code: "QUERY_SYNTAX", meta: { locs: [{ line: 1, col: 1.5, msg: "bad" }] } },
  { code: "QUERY_SYNTAX", meta: { locs: [{ line: 1, col: 1 }] } },
])("malformed diagnostics use the safe error: %j", async (body) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify(body), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    }),
  );
  vi.spyOn(console, "error").mockImplementation(() => {});
  await expect(queryLogs({ query: "{}" })).rejects.toThrow("Unexpected error");
});

test("aborted queries are not logged or replaced with unexpected errors", async () => {
  const aborted = new DOMException("Request aborted", "AbortError");
  vi.spyOn(globalThis, "fetch").mockRejectedValue(aborted);
  const log = vi.spyOn(console, "error").mockImplementation(() => {});

  await expect(queryLogs({ query: "{}" })).rejects.toBe(aborted);
  expect(log).not.toHaveBeenCalled();
});
