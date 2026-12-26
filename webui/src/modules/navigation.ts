import { createMemo } from "solid-js";
import { useHotkey } from "./hotkeys";
import { appHotkeys } from "./keymap";

interface NavigatableItem {
  element: HTMLElement | null;
}

interface NavigationOptions<T> {
  initialPosition?: number;
  ignoreInputs?: boolean;
  scrollMarginTop?: (item: T) => number;
}

export function createNavigatable<T extends NavigatableItem>(
  items: () => T[],
  options: NavigationOptions<T> = {},
) {
  const navigation = createMemo<{ items: T[]; position: number; active: T | null }>(() => {
    const entries = items();
    const position = options.initialPosition ?? -1;
    return { items: entries, position, active: entries[position] ?? null };
  });

  useHotkey(appHotkeys.down, () => move(1), { ignoreInputs: options.ignoreInputs ?? true });
  useHotkey(appHotkeys.up, () => move(-1), { ignoreInputs: options.ignoreInputs ?? true });

  // keep the last position so keyboard navigation can resume after deselection.
  function current() {
    const state = navigation();
    return state.items[state.position];
  }

  function active() {
    return navigation().active;
  }

  function select(index: number | null) {
    const state = navigation();
    let item: T | null = null;
    if (index !== null) {
      item = state.items[index] ?? null;
      state.position = index;
    }
    if (state.active === item) return;
    state.active?.element?.setAttribute("aria-selected", "false");
    item?.element?.setAttribute("aria-selected", "true");
    state.active = item;
  }

  function move(delta: number) {
    const state = navigation();
    if (!state.items.length) return;
    let index = 0;
    if (state.position >= 0) {
      index = Math.max(0, Math.min(state.items.length - 1, state.position + delta));
    }
    const item = state.items[index]!;
    select(index);
    const element = item.element!;
    if (options.scrollMarginTop) {
      element.style.scrollMarginTop = `${options.scrollMarginTop(item)}px`;
    }
    element.scrollIntoView({ block: "nearest", inline: "nearest" });
  }

  function point(event: PointerEvent) {
    if (event.pointerType === "touch") return;
    const element = (event.target as Element).closest<HTMLElement>("[data-navigation-index]");
    let index: number | null = null;
    if (element) index = Number(element.dataset.navigationIndex);
    select(index);
  }

  return { items: () => navigation().items, current, active, select, point };
}
