import { defineAppHotkeys } from "@tanstack/hotkeys";

declare module "@tanstack/hotkeys" {
  interface HotkeyMeta {
    scope?: string;
    group?: string;
  }
}

export const appHotkeys = defineAppHotkeys({
  queryEdit: { hotkey: "A", scope: "query", meta: { name: "Focus query", scope: "Query" } },
  queryRun: { hotkey: "Mod+Enter", scope: "query", meta: { name: "Run query", scope: "Query" } },
  queryClose: { hotkey: "Escape", scope: "query", meta: { name: "Unfocus", scope: "Query" } },
  queryRemove: {
    hotkey: "Mod+Backspace",
    scope: "query",
    meta: { name: "Remove expression", scope: "Query" },
  },
  historyOpen: { hotkey: "H", scope: "query", meta: { name: "Query history", scope: "Query" } },

  up: { hotkey: "K", meta: { name: "Up", scope: "Navigation", group: "Up / Down" } },
  down: { hotkey: "J", meta: { name: "Down", scope: "Navigation", group: "Up / Down" } },
  select: { hotkey: "Enter", meta: { name: "Select item", scope: "Navigation" } },
  close: { hotkey: "Escape", meta: { name: "Close", scope: "Navigation" } },
  attributesOpen: { hotkey: "O", meta: { name: "Toggle log attributes", scope: "Navigation" } },

  attributeInclude: { hotkey: "F", meta: { name: "Include attribute", scope: "Attributes" } },
  attributeExclude: { hotkey: "D", meta: { name: "Exclude attribute", scope: "Attributes" } },
  copy: { hotkey: "Y", meta: { name: "Copy value", scope: "Attributes" } },

  hotkeysOpen: { hotkey: "?", meta: { name: "Keyboard shortcuts", scope: "" } },
  hotkeysToggle: { hotkey: "Mod+.", meta: { name: "Toggle shortcut button", scope: "" } },
});

export type KeymapKey = (typeof appHotkeys)[keyof typeof appHotkeys];
