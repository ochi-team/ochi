import { createSignal } from "solid-js";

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

function isComplete(key: string) {
  try {
    return localStorage.getItem(key) === "done";
  } catch (err) {
    console.error("failed to get onboard flag", err);
    return false;
  }
}
