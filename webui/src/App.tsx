import { Title } from "@solidjs/meta";
import { Loading } from "solid-js";
import { Router } from "./router";
import "./App.css";

import { HotkeysProvider } from "./modules/hotkeys";
import { appHotkeys } from "./modules/keymap";
import { loadCustomHotkeys, saveCustomHotkeys } from "./modules/hotkeys";

// TODO: come up with abort controller handling,
// currently it's per component, doesn't feel convinient,
// if so - document why in the code style doc
// TODO: come up with a resource management, client and boundaries (errored, loading),
// currently they addup a lot of code to apply, but the project doesn't have a structure either
export default function App() {
  return (
    <HotkeysProvider
      scope="global"
      appHotkeys={appHotkeys}
      customHotkeys={loadCustomHotkeys()}
      onCustomHotkeysChange={saveCustomHotkeys}
    >
      <Router>
        {(props) => (
          <>
            <Title>Ochi logs viewer</Title>
            <Loading fallback={<main class="px-4 py-12">Loading…</main>}>{props.children}</Loading>
          </>
        )}
      </Router>
    </HotkeysProvider>
  );
}
