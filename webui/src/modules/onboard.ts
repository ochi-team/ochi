import { createSignal } from "solid-js";

const MAX_EXAMPLE_QUERIES = 3;

export function createOnboard(name: string) {
  const key = `ochi.onboard.${name}`;
  const [pending, setPending] = createSignal(!isComplete(key));

  function complete() {
    setPending(false);
    try {
      localStorage.setItem(key, "done");
    } catch (err) {
      console.error("failed to save onboard flag", err);
    }
  }

  return { pending, complete };
}

export function createExampleOnboard() {
  const key = "ochi.onboard.example";
  const [uses, setUses] = createSignal(readExampleUses(key));

  function complete() {
    const next = Math.min(uses() + 1, MAX_EXAMPLE_QUERIES);
    setUses(next);
    try {
      localStorage.setItem(key, String(next));
    } catch (err) {
      console.error("failed to save example usage", err);
    }
  }

  return { pending: () => uses() < MAX_EXAMPLE_QUERIES, complete };
}

function readExampleUses(key: string) {
  try {
    const value = Number(localStorage.getItem(key));
    if (Number.isInteger(value) && value >= 0) return Math.min(value, MAX_EXAMPLE_QUERIES);
  } catch (err) {
    console.error("failed to get example usage", err);
  }
  return 0;
}

function isComplete(key: string) {
  try {
    return localStorage.getItem(key) === "done";
  } catch (err) {
    console.error("failed to get onboard flag", err);
    return false;
  }
}
