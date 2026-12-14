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
      create(context) {
        if (!context.filename.endsWith(".tsx")) return {};

        return {
          JSXElement(node) {
            if (
              node.openingElement.name.type !== "JSXIdentifier" ||
              node.openingElement.name.name !== "svg"
            )
              return;

            const children = node.children.filter(
              (child) => child.type !== "JSXText",
            );
            const child = children[0];
            if (
              children.length === 1 &&
              child.type === "JSXElement" &&
              child.openingElement.name.type === "JSXIdentifier" &&
              child.openingElement.name.name === "use"
            )
              return;

            context.report({ node, messageId: "useOnly" });
          },
        };
      },
    },
  },
};
