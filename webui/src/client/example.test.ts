import { afterEach, expect, test, vi } from "vitest";
import { exampleQuery } from "./example";
import { config } from "@/config";

afterEach(() => vi.restoreAllMocks());

test.each([null, '[-15m,now] {"service"="api"}'])("loads an example: %s", async (query) => {
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(Response.json({ query }));
  const controller = new AbortController();
  await expect(exampleQuery(controller.signal)).resolves.toBe(query);
  expect(fetch).toHaveBeenCalledWith(`${config.ochiHost}/example`, { signal: controller.signal });
});

test.each([null, {}, { query: 3 }])("rejects malformed examples: %j", async (body) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(Response.json(body));
  await expect(exampleQuery()).rejects.toThrow("Invalid example query response");
});

test("rejects failed requests", async () => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 503 }));
  await expect(exampleQuery()).rejects.toThrow("HTTP 503");
});
