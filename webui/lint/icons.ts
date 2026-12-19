export interface JSXElement {
  type: "JSXElement";
  openingElement: {
    name: { type: "JSXIdentifier"; name: string } | { type: "JSXMemberExpression" | "JSXNamespacedName" };
  };
  children: JSXChild[];
}

export type JSXChild =
  | JSXElement
  | { type: "JSXText" | "JSXExpressionContainer" | "JSXSpreadChild" }
  | { type: "JSXFragment"; children: JSXChild[] };

interface RuleContext {
  filename: string;
  report(report: { node: JSXElement; messageId: "useOnly" }): void;
}

export default {
  meta: { name: "icons" },
  rules: {
    "svg-use-only": {
      meta: {
        type: "problem",
        schema: [],
        messages: {
          useOnly:
            "SVG elements must contain exactly one <use> child. Move shapes to public/icons.svg.",
        },
      },
      create(context: RuleContext) {
        if (!context.filename.endsWith(".tsx")) return {};

        return {
          JSXElement(node: JSXElement) {
            if (!isInvalidSvg(node)) return;

            context.report({ node, messageId: "useOnly" });
          },
        };
      },
    },
  },
};

export function isInvalidSvg(node: JSXElement): boolean {
  if (node.openingElement.name.type !== "JSXIdentifier" || node.openingElement.name.name !== "svg")
    return false;

  const children = node.children.filter((child) => child.type !== "JSXText");
  const child = children[0];
  return !(
    children.length === 1 &&
    child.type === "JSXElement" &&
    child.openingElement.name.type === "JSXIdentifier" &&
    child.openingElement.name.name === "use"
  );
}
