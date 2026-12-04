import { createEffect } from "solid-js";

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
  // the actual text content of the editor
  let renderedValue: string | undefined;
  // means the glyph typing is in progress, the displayed content is not in the state
  let composing = false;

  function renderValue(value: string, force = false) {
    if (composing || (!force && renderedValue === value && editor.textContent === value)) return;

    renderSource(editor, value, syntaxSpans(value));
    renderedValue = value;
  }

  function updateValue(value: string) {
    renderValue(value);
    props.setValue(value);
  }

  createEffect(
    () => props.value,
    (value) => renderValue(value),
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
      onCompositionStart={() => {
        composing = true;
      }}
      onCompositionEnd={() => {
        composing = false;
        const value = editor.textContent ?? "";
        renderValue(value, true);
        props.setValue(value);
      }}
      onBeforeInput={(event) => {
        if (composing || event.isComposing) return;

        // https://w3c.github.io/input-events/#interface-InputEvent-Attributes
        if (event.inputType === "insertParagraph" || event.inputType === "insertLineBreak") {
          event.preventDefault();
        }
      }}
      onCopy={(e) => transferSelection(editor, e, updateValue)}
      onCut={(e) => transferSelection(editor, e, updateValue)}
      onPaste={(event) => {
        const saved = captureSelection(editor);
        if (!event.clipboardData || !saved) return;

        event.preventDefault();
        const text = event.clipboardData.getData("text/plain").replace(/\r\n|[\r\n]/g, " ");
        if (text) replaceSelection(editor, saved, text, updateValue);
      }}
      onInput={(event) => {
        if (composing || event.isComposing || editor.textContent == props.value) return;

        updateValue(editor.textContent ?? "");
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
    //  data-query-role attr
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

function captureSelection(root: HTMLElement): SourceSelection | null {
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
    anchor: sourceOffset(root, selection.anchorNode, selection.anchorOffset),
    focus: sourceOffset(root, selection.focusNode, selection.focusOffset),
  };
}

function sourceOffset(root: HTMLElement, node: Node, offset: number): number {
  const range = root.ownerDocument.createRange();
  range.selectNodeContents(root);
  range.setEnd(node, offset);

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

function transferSelection(
  editor: HTMLDivElement,
  event: ClipboardEvent,
  setValue: (value: string) => void,
): void {
  const saved = captureSelection(editor);
  if (!event.clipboardData || !saved || saved.anchor === saved.focus) return;

  const start = Math.min(saved.anchor, saved.focus);
  const end = Math.max(saved.anchor, saved.focus);
  const selectedContent = (editor.textContent ?? "").slice(start, end);
  event.clipboardData.setData("text/plain", selectedContent);
  event.preventDefault();
  if (event.type === "cut") replaceSelection(editor, saved, "", setValue);
}

function replaceSelection(
  editor: HTMLDivElement,
  saved: SourceSelection,
  text: string,
  setValue: (value: string) => void,
): void {
  const source = editor.textContent ?? "";
  const start = Math.min(saved.anchor, saved.focus);
  const end = Math.max(saved.anchor, saved.focus);
  const value = source.slice(0, start) + text + source.slice(end);
  setValue(value);
  const caret = start + text.length;
  restoreSelection(editor, { anchor: caret, focus: caret });
}
