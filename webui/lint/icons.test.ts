import { expect, test } from "vitest";
import { isInvalidSvg, type JSXChild, type JSXElement } from "./icons";

test("svg requires exactly one use child", () => {
  const use = element("use");
  const path = element("path");
  const text: JSXChild = { type: "JSXText" };
  const expression: JSXChild = { type: "JSXExpressionContainer" };
  const fragment: JSXChild = { type: "JSXFragment", children: [use] };

  function check(name: string, children: JSXChild[], invalid: boolean) {
    expect(isInvalidSvg(element(name, children))).toBe(invalid);
  }

  check("svg", [use], false);
  check("svg", [text, use, text], false);
  check("div", [element("span")], false);
  // The parser represents text outside braces, including /* comment */, as JSXText.
  check("svg", [text, use], false);

  check("svg", [], true);
  check("svg", [path], true);
  check("svg", [use, use], true);
  check("svg", [use, path], true);
  check("svg", [expression], true);
  check("svg", [expression, use], true);
  check("svg", [fragment], true);
});

function element(name: string, children: JSXChild[] = []): JSXElement {
  return {
    type: "JSXElement",
    openingElement: { name: { type: "JSXIdentifier", name } },
    children,
  };
}
