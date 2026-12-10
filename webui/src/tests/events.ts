import { browserPlatform } from "@/modules/hotkeys";
import { flush } from "solid-js";

export function pushModBackspace(d: Node) {
  const mac = browserPlatform() === "mac";
  const event = new KeyboardEvent("keydown", {
    bubbles: true,
    cancelable: true,
    key: "Backspace",
    metaKey: mac,
    ctrlKey: !mac,
  });
  d.dispatchEvent(event);
  flush();
  return event;
}
