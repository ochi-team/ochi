import { config } from "@/config";

export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue };
export type LogEntry = Record<string, JsonValue>;

type QueryResponse = {
  lines: LogEntry[];
};

export type QuerySyntaxErrorLoc = {
  line: number;
  col: number;
  msg: string;
};

export class QuerySyntaxError extends Error {
  readonly locs: QuerySyntaxErrorLoc[];

  constructor(locs: QuerySyntaxErrorLoc[]) {
    super(locs[0]?.msg ?? "Query syntax error");
    this.name = "QuerySyntaxError";
    this.locs = locs;
  }
}

type QueryLogsParams = {
  query: string;
  signal?: AbortSignal;
  tenantID?: string;
};

const queryEndpoint = `${config.ochiHost}/query`;

export function buildLoqlQuery(timeRangeQueryToken: string, query: string): string {
  return `[${timeRangeQueryToken}, now] ${query}`;
}

export async function queryLogs(params: QueryLogsParams): Promise<QueryResponse> {
  const response = await fetch(queryEndpoint, {
    method: "POST",
    headers: {
      "content-type": "application/loql",
    },
    body: params.query,
    signal: params.signal,
  });

  if (!response.ok) {
    try {
      const body = await response.json();
      const parsedError = parseQueryErrorResponse(body);
      if (parsedError) throw parsedError;
      throw new Error(`Query failed with HTTP ${response.status}: ${body}`);
    } catch (err) {
      if (err instanceof QuerySyntaxError) throw err;

      console.error("Query request failed", err);
      throw new Error("Unexpected error", { cause: err });
    }
  }

  return parseQueryLogsResponse(await response.json());
}

// TODO: this takes a lot of effert to cast an unknown json object.
// all the known solutions either require a huge bundle size
// OR carry a huge toolchain like typia with go compiler.
// we can create a small solution based on ts and codegen.
function parseQueryLogsResponse(obj: unknown): QueryResponse {
  if (!obj || typeof obj !== "object" || !("lines" in obj) || !Array.isArray(obj.lines)) {
    throw new Error("Invalid query response");
  }
  for (const line of obj.lines) {
    if (!line || typeof line !== "object") {
      throw new Error("Invalid log entry");
    }
  }
  return { lines: obj.lines };
}

function parseQueryErrorResponse(obj: unknown): Error {
  if (
    obj &&
    typeof obj === "object" &&
    "code" in obj &&
    obj.code === "QUERY_SYNTAX" &&
    "meta" in obj &&
    obj.meta &&
    typeof obj.meta === "object" &&
    "locs" in obj.meta &&
    Array.isArray(obj.meta.locs) &&
    obj.meta.locs.length > 0 &&
    obj.meta.locs.every(isQuerySyntaxErrorLoc)
  ) {
    return new QuerySyntaxError(obj.meta.locs);
  }

  return new Error("Unexpected error");
}

function isQuerySyntaxErrorLoc(loc: unknown): loc is QuerySyntaxErrorLoc {
  return (
    !!loc &&
    typeof loc === "object" &&
    "line" in loc &&
    typeof loc.line === "number" &&
    Number.isInteger(loc.line) &&
    loc.line > 0 &&
    "col" in loc &&
    typeof loc.col === "number" &&
    Number.isInteger(loc.col) &&
    loc.col > 0 &&
    "msg" in loc &&
    typeof loc.msg === "string"
  );
}
