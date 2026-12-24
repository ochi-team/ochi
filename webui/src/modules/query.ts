import type { JsonValue } from "@/client/query";
import { removeQueryNode } from "./queryRemoval";
import { parseQuerySyntax, type QueryComparisonNode, type QuerySyntax } from "./querySyntax";

export const queryTimeRangeRegex = /^\s*\[\s*([^\s,[\]][^,[\]]*?)\s*,\s*[^\s,[\]][^,[\]]*?\s*\]\s*/;

export function toggleAttributeFilter(
  query: string,
  key: string,
  value: JsonValue,
  exclude: boolean,
) {
  let matches = matchingAttributeFilters(parseQuerySyntax(query), key, value, exclude);
  if (matches.length) {
    // reparse after each removal because group and operator ranges can change
    while (matches.length) {
      const result = removeQueryNode(query, matches[0]);
      if (!result) throw new Error("Attribute filter node must be removable");
      query = result.query;
      matches = matchingAttributeFilters(parseQuerySyntax(query), key, value, exclude);
    }

    return query;
  }

  const opposite = matchingAttributeFilters(parseQuerySyntax(query), key, value, !exclude);
  if (opposite.length) {
    let operator = "=";
    if (exclude) operator = "!=";

    // it edits right-to-left so changing an operator length
    // does not invalidate remaining offsets
    for (const node of opposite.sort((left, right) => right.start - left.start)) {
      query = query.slice(0, node.operator.start) + operator + query.slice(node.operator.end);
    }
    return query;
  }

  return appendAttributeFilter(query, key, value, exclude);
}

export function matchingAttributeFilters(
  syntax: QuerySyntax,
  key: string,
  value: JsonValue,
  exclude: boolean,
): QueryComparisonNode[] {
  let operator = "=";
  if (exclude) operator = "!=";
  return [...syntax.roots, ...syntax.parents.keys()].filter(
    (node): node is QueryComparisonNode =>
      node.kind === "comparison" &&
      syntax.source.slice(node.operator.start, node.operator.end) === operator &&
      decodedQueryLiteral(syntax.source.slice(node.key.start, node.key.end)) === key &&
      decodedQueryLiteral(syntax.source.slice(node.value.start, node.value.end)) === String(value),
  );
}

function decodedQueryLiteral(value: string) {
  if (value.startsWith('"') || value.startsWith("'")) {
    return value.slice(1, -1).replace(/\\([\s\S])/g, "$1");
  }
  return value;
}

export function appendAttributeFilter(
  query: string,
  key: string,
  value: JsonValue,
  exclude: boolean,
) {
  const syntax = parseQuerySyntax(query);
  const expression = syntax.regions.find((region) => region.kind === "queryExpression");
  const pipe = syntax.regions.find((region) => region.kind === "pipeSuffix");

  let operator = "=";
  if (exclude) operator = "!=";

  const comparison = `${queryLiteral(key)}${operator}${quotedQueryLiteral(String(value))}`;
  const end = pipe?.start ?? query.length;
  let prefix = query.slice(0, end).trimEnd();

  if (expression?.kind === "queryExpression") {
    let source = query.slice(expression.start, expression.end);
    // AND must apply to the whole OR expression
    if (expression.roots.some((root) => root.kind === "or")) source = `(${source})`;
    prefix = query.slice(0, expression.start) + source + " AND";
  }

  const parts = [prefix, comparison];
  if (pipe) parts.push(query.slice(pipe.start));
  return parts.filter((part) => part.length > 0).join(" ");
}

function queryLiteral(value: string) {
  if (/^[a-z0-9_-]+$/.test(value) && !/^(and|or)$/i.test(value)) return value;
  return quotedQueryLiteral(value);
}

function quotedQueryLiteral(value: string) {
  // LOQL escapes the next character, not JSON escape sequences
  return '"' + value.replaceAll("\\", "\\\\").replaceAll('"', '\\"') + '"';
}

export function setQueryExtractingRange(query: string) {
  const range = /^\s*\[\s*(-\d+[smhd])\s*,\s*now\s*\]/.exec(query)?.[1] ?? "";
  return { query, range };
}

export function setRangeSubstitutingQuery(query: string, range: string) {
  return {
    query: query.trim()
      ? query.replace(queryTimeRangeRegex, `[${range}, now] `)
      : `[${range}, now]`,
    range,
  };
}
