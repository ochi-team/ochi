import { config } from "@/config";

export async function exampleQuery(signal?: AbortSignal): Promise<string | null> {
  const response = await fetch(`${config.ochiHost}/example`, { signal });
  if (!response.ok) throw new Error(`Example query failed with HTTP ${response.status}`);

  const body: unknown = await response.json();
  if (
    !body ||
    typeof body !== "object" ||
    !("query" in body) ||
    (body.query !== null && typeof body.query !== "string")
  ) {
    throw new Error("Invalid example query response");
  }
  return body.query;
}
