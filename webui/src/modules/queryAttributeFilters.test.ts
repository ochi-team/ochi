import { expect, test } from "vitest";
import { matchingAttributeFilters, toggleAttributeFilter } from "./query";
import { parseQuerySyntax } from "./querySyntax";

test.each([
  { query: "level=ERROR", key: "level", value: "ERROR", include: ["level=ERROR"], exclude: [] },
  {
    query: "{ 'level' != 'ERROR' }",
    key: "level",
    value: "ERROR",
    include: [],
    exclude: ["'level' != 'ERROR'"],
  },
  {
    query: "(status=0 OR success=false)",
    key: "status",
    value: 0,
    include: ["status=0"],
    exclude: [],
  },
  {
    query: "(status=0 OR success=false)",
    key: "success",
    value: false,
    include: ["success=false"],
    exclude: [],
  },
  {
    query: '"odd key"="a\\"b\\\\c"',
    key: "odd key",
    value: 'a"b\\c',
    include: ['"odd key"="a\\"b\\\\c"'],
    exclude: [],
  },
  { query: 'message=""', key: "message", value: "", include: ['message=""'], exclude: [] },
  {
    query: "level~ERROR OR level!=WARN | level=ERROR",
    key: "level",
    value: "ERROR",
    include: [],
    exclude: [],
  },
  { query: 'message="level=ERROR"', key: "level", value: "ERROR", include: [], exclude: [] },
])("recognizes attribute comparisons: $query / $key", ({ query, key, value, include, exclude }) => {
  const syntax = parseQuerySyntax(query);
  expect({
    include: matchingAttributeFilters(syntax, key, value, false).map((node) =>
      query.slice(node.start, node.end),
    ),
    exclude: matchingAttributeFilters(syntax, key, value, true).map((node) =>
      query.slice(node.start, node.end),
    ),
  }).toEqual({ include, exclude });
});

test.each([
  { query: "level=ERROR", exclude: false, expected: "" },
  { query: "level!=ERROR", exclude: true, expected: "" },
  {
    query: "[-5m, now] {} (level=ERROR AND status=500) | count",
    exclude: false,
    expected: "[-5m, now] {} (status=500) | count",
  },
  { query: "{level=ERROR OR service=api}", exclude: false, expected: "{service=api}" },
  {
    query: "level=ERROR AND (level='ERROR' OR status=500)",
    exclude: false,
    expected: "(status=500)",
  },
  {
    query: "[-5m, now] {} level=ERROR | count",
    exclude: true,
    expected: "[-5m, now] {} level!=ERROR | count",
  },
  { query: "{level!=ERROR}", exclude: false, expected: "{level=ERROR}" },
])("toggles the matching node: $query / $exclude", ({ query, exclude, expected }) => {
  expect(toggleAttributeFilter(query, "level", "ERROR", exclude)).toBe(expected);
});
