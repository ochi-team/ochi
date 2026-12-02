import { render } from "@solidjs/testing-library";
import { createSignal, untrack } from "solid-js";
import { expect, test } from "vitest";
import { page, userEvent } from "vitest/browser";

import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";

import QueryEditor from "./QueryEditor";

test.each(["{Enter}", "{Shift>}{Enter}{/Shift}"])(
  "QueryEditor ignores native line-break input: %s",
  async (keys) => {
    const [query, setQuery] = createSignal("tenant=42");
    render(() => (
      <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
        <QueryEditor query={query()} setQuery={setQuery} setInputRef={() => {}} />
      </HotkeysProvider>
    ));
    const editor = page.getByRole("textbox", { name: "LOQL query" });
    await editor.click();
    await userEvent.keyboard("{End}{ArrowLeft}");
    await userEvent.keyboard(keys);

    expect(untrack(query)).toBe("tenant=42");
    expect(editor.element().textContent).toBe("tenant=42");

    await userEvent.keyboard("x");
    expect(untrack(query)).toBe("tenant=4x2");
    expect(editor.element().textContent).toBe("tenant=4x2");
  },
);
