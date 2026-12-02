import { createEffect, createMemo } from "solid-js";

import { parseQuerySyntax, type QuerySourceRange } from "@/modules/querySyntax";

interface EditorProps {
  value: string;
  setValue: (value: string) => void;
  setInputRef: (input: HTMLElement) => void;
  label: string;
  placeholder: string;
}

export default function Editor(props: EditorProps) {
  let editor!: HTMLDivElement;
  let renderedValue: string | undefined;
  let renderedSpans: EditorSpan[] | undefined;

  const valueSpans = createMemo(() => syntaxSpans(props.value));

  createEffect(
    () => ({ value: props.value, spans: valueSpans() }),
    ({ value, spans }) => {
      if (renderedValue === value && renderedSpans === spans && editor.textContent === value)
        return;
      renderSource(editor, value, spans);
      renderedValue = value;
      renderedSpans = spans;
    },
  );

  return (
    <div
      ref={(element) => {
        editor = element;
        props.setInputRef(element);
      }}
      contenteditable="plaintext-only"
      role="textbox"
      aria-label={props.label}
      aria-placeholder={props.placeholder}
      data-placeholder={props.placeholder}
      onBeforeInput={(event) => {
        // https://w3c.github.io/input-events/#interface-InputEvent-Attributes
        if (event.inputType === "insertParagraph" || event.inputType === "insertLineBreak") {
          event.preventDefault();
        }
      }}
      onInput={() => {
        const value = singleLineSource(editor);
        if (value !== editor.textContent || editor.querySelector("div, p, br")) {
          const selection = captureSelection(editor, singleLineSource);
          renderSource(editor, value, syntaxSpans(value));
          if (selection) restoreSelection(editor, selection);
        }
        props.setValue(value);
      }}
      class="max-h-full min-w-0 flex-1 overflow-auto bg-transparent font-mono text-13 whitespace-pre text-gray-12 outline-none! empty:before:pointer-events-none empty:before:text-gray-11 empty:before:content-[attr(data-placeholder)]"
      spellcheck="false"
    />
  );
}

// styled query token, role defines what class it gets in the end
export interface EditorSpan extends QuerySourceRange {
  role: "key" | "operator" | "value" | "and" | "or";
  class?: string;
}

function syntaxSpans(query: string): EditorSpan[] {
  const pending = [...parseQuerySyntax(query).roots];
  const spans: EditorSpan[] = [];

  while (pending.length) {
    const node = pending.pop()!;
    if (node.kind === "comparison") {
      spans.push(
        { ...node.key, role: "key", class: "text-dark-accent-foreground" },
        { ...node.operator, role: "operator" },
        { ...node.value, role: "value" },
      );
    } else if (node.kind === "group") {
      pending.push(node.expression);
    } else {
      if (node.operator) spans.push({ ...node.operator, role: node.kind });
      pending.push(node.left, node.right);
    }
  }

  spans.sort((left, right) => left.start - right.start);
  return spans;
}

function renderSource(root: HTMLElement, value: string, spans: EditorSpan[]): void {
  const document = root.ownerDocument;
  const fragment = document.createDocumentFragment();

  let offset = 0;
  for (const span of spans) {
    if (offset < span.start) {
      // raw gap: like spacing, brackets
      fragment.append(document.createTextNode(value.slice(offset, span.start)));
    }

    const element = document.createElement("span");
    element.dataset.queryRole = span.role;
    element.dataset.sourceStart = String(span.start);
    element.dataset.sourceEnd = String(span.end);
    element.textContent = value.slice(span.start, span.end);
    if (span.class) element.className = span.class;

    // styled query token
    fragment.append(element);
    offset = span.end;
  }

  // rest of the raw text
  if (offset < value.length) fragment.append(document.createTextNode(value.slice(offset)));

  const selection = captureSelection(root);
  root.replaceChildren(fragment);
  if (selection) restoreSelection(root, selection);
}

interface SourceSelection {
  anchor: number;
  focus: number;
}

// escapes input nodes keeping only test replacing inner html tags to spacing
function singleLineSource(root: Node): string {
  const clone = root.cloneNode(true);
  const walker = root.ownerDocument!.createTreeWalker(clone, NodeFilter.SHOW_ELEMENT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const element = node as Element;
    if (element.tagName === "BR") {
      element.replaceWith("\n");
    } else if (element.tagName === "DIV" || element.tagName === "P") {
      if (element.previousSibling) element.before("\n");
      const next = element.nextSibling;
      if (next && !(next instanceof Element && next.matches("div, p"))) {
        element.after("\n");
      }
    }
  }

  return (clone.textContent ?? "").replace(/\r\n?|\n/g, " ");
}

function captureSelection(
  root: HTMLElement,
  readSource?: (root: Node) => string,
): SourceSelection | null {
  const selection = root.ownerDocument.getSelection();
  if (
    !selection?.anchorNode ||
    !selection.focusNode ||
    !root.contains(selection.anchorNode) ||
    !root.contains(selection.focusNode)
  ) {
    // selection crossed the editor boundary
    return null;
  }

  return {
    anchor: sourceOffset(root, selection.anchorNode, selection.anchorOffset, readSource),
    focus: sourceOffset(root, selection.focusNode, selection.focusOffset, readSource),
  };
}

function sourceOffset(
  root: HTMLElement,
  node: Node,
  offset: number,
  readSource?: (root: Node) => string,
): number {
  const range = root.ownerDocument.createRange();
  range.selectNodeContents(root);
  range.setEnd(node, offset);

  if (readSource) {
    return readSource(range.cloneContents()).length;
  }

  return range.toString().length;
}

function restoreSelection(root: HTMLElement, saved: SourceSelection): void {
  const selection = root.ownerDocument.getSelection();
  if (!selection) return;

  const anchor = sourcePosition(root, saved.anchor);
  const focus = sourcePosition(root, saved.focus);

  selection.setBaseAndExtent(anchor.node, anchor.offset, focus.node, focus.offset);
}

function sourcePosition(root: HTMLElement, offset: number): { node: Node; offset: number } {
  const walker = root.ownerDocument.createTreeWalker(root, NodeFilter.SHOW_TEXT);
  let last: Node | null = null;

  let remaining = offset;
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const length = node.textContent?.length ?? 0;
    // the position is inside or in the end of the node
    if (remaining <= length) return { node, offset: remaining };

    remaining -= length;
    last = node;
  }

  if (last) return { node: last, offset: last.textContent?.length ?? 0 };

  return { node: root, offset: 0 };
}
