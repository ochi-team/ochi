import { render } from "@solidjs/testing-library";
import { flush } from "solid-js";
import { afterEach, expect, test, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import { HotkeysProvider } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import HotkeySheet from "./HotkeySheet";

afterEach(() => vi.restoreAllMocks());

test("Cmd+. toggles the shortcut button and hides an open sheet", async () => {
  vi.spyOn(navigator, "userAgent", "get").mockReturnValue("MacIntel");
  render(() => (
    <HotkeysProvider scope="global" appHotkeys={appHotkeys}>
      <HotkeySheet />
    </HotkeysProvider>
  ));
  flush();

  const trigger = page.getByRole("button", { name: "Keyboard shortcuts" });
  const sheet = page.getByRole("dialog", { name: "Keyboard shortcuts" });
  await expect.element(trigger).toBeVisible();
  await userEvent.keyboard("{Meta>}.{/Meta}");
  await expect.element(trigger).not.toBeInTheDocument();
  await userEvent.keyboard("?");
  await expect.element(sheet).toBeVisible();
  await expect.element(trigger).not.toBeInTheDocument();
  await userEvent.keyboard("{Escape}");
  await expect.element(sheet).not.toBeInTheDocument();
  await expect.element(trigger).not.toBeInTheDocument();
  await userEvent.keyboard("{Meta>}.{/Meta}");
  await expect.element(trigger).toBeVisible();

  await trigger.click();
  await expect.element(sheet).toBeVisible();
  await userEvent.keyboard("{Meta>}.{/Meta}");
  await expect.element(trigger).not.toBeInTheDocument();
  await expect.element(sheet).not.toBeInTheDocument();
  await userEvent.keyboard("{Meta>}.{/Meta}");
  await expect.element(trigger).toBeVisible();
  await expect.element(sheet).not.toBeInTheDocument();
});
