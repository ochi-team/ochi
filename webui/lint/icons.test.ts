import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "vitest";

const root = fileURLToPath(new URL("../", import.meta.url));
const oxlint = join(root, "node_modules/oxlint/bin/oxlint");

test("svg requires exactly one use child", () => {
  const dir = mkdtempSync(join(root, ".svg-rule-test-"));
  try {
    function check(source: string, errors: number) {
      const file = join(dir, "icon.tsx");
      writeFileSync(file, `export const Icon = () => (${source});\n`);
      const result = spawnSync(
        process.execPath,
        [oxlint, "--config", "oxlint.config.ts", "--format", "json", file],
        {
          cwd: root,
          encoding: "utf8",
        },
      );
      expect(result.error).toBeUndefined();
      const output = JSON.parse(result.stdout);
      expect(
        output.diagnostics.filter(
          (diagnostic: { code: string }) => diagnostic.code === "icons(svg-use-only)",
        ),
      ).toHaveLength(errors);
    }

    check('<svg><use href="/icons.svg#play" /></svg>', 0);
    check('<svg>\n  <use href="/icons.svg#play" />\n</svg>', 0);
    check("<div><span /></div>", 0);
    check('<svg>/* comment */<use href="/icons.svg#play" /></svg>', 0);
    check("<svg />", 1);
    check("<svg></svg>", 1);
    check('<svg><path d="M0 0" /></svg>', 1);
    check("<svg><use /><use /></svg>", 1);
    check("<svg><use /><path /></svg>", 1);
    check("<svg>text<use /></svg>", 0);
    check("<svg>{icon}</svg>", 1);
    check("<svg>{/* comment */}<use /></svg>", 1);
    check("<svg><><use /></></svg>", 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
