import { createEffect } from "solid-js";

import { parseQuerySyntax, type QuerySourceRange } from "@/modules/querySyntax";

interface EditorProps {
  value: string;
  setValue: (value: string) => void;
  setInputRef: (input: HTMLElement) => void;
  label: string;
  placeholder: string;
}

interface EditorState {
  renderedValue: string | undefined;
  composing: boolean;
  editSnapshot: EditorSnapshot | null;
  undo: EditorEdit[];
  redo: EditorEdit[];
}

export default function Editor(props: EditorProps) {
  let editor!: HTMLDivElement;
  const state: EditorState = {
    renderedValue: undefined,
    composing: false,
    editSnapshot: null,
    undo: [],
    redo: [],
  };

  createEffect(
    () => props.value,
    (value) => syncValue(editor, state, value),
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
        state.editSnapshot = captureState(editor);
        state.composing = true;
      }}
      onCompositionEnd={() => {
        state.composing = false;
        updateValue(editor, state, props.setValue, editor.textContent ?? "");
      }}
      onKeyDown={(event) => handleKeyDown(editor, state, props.setValue, event)}
      onBeforeInput={(event) => {
        if (state.composing || event.isComposing) return;

        // https://w3c.github.io/input-events/#interface-InputEvent-Attributes
        if (event.inputType === "historyUndo" || event.inputType === "historyRedo") {
          event.preventDefault();
          restoreHistory(editor, state, props.setValue, event.inputType === "historyRedo");
          return;
        }

        state.editSnapshot = captureState(editor);
        if (event.inputType === "insertParagraph" || event.inputType === "insertLineBreak") {
          event.preventDefault();
        }
      }}
      onCopy={(event) => handleClipboard(editor, state, event, props.setValue)}
      onCut={(event) => handleClipboard(editor, state, event, props.setValue)}
      onPaste={(event) => handleClipboard(editor, state, event, props.setValue)}
      onInput={(event) => {
        if (state.composing || event.isComposing || editor.textContent === props.value) return;

        updateValue(editor, state, props.setValue, editor.textContent ?? "");
      }}
      class="max-h-full min-w-0 flex-1 overflow-auto bg-transparent font-mono text-13 whitespace-pre text-gray-12 outline-none! empty:before:pointer-events-none empty:before:text-gray-11 empty:before:content-[attr(data-placeholder)]"
      spellcheck="false"
    />
  );
}

function syncValue(editor: HTMLElement, state: EditorState, value: string) {
  if (state.composing) return;
  if (state.renderedValue === value && editor.textContent === value) return;

  if (state.renderedValue !== value) {
    // TODO: make external query replacements undoable instead of resetting history,
    // e.g. setValue call from history component
    state.undo.length = 0;
    state.redo.length = 0;
    state.editSnapshot = null;
  }

  renderSource(editor, value, syntaxSpans(value));
  state.renderedValue = value;
}

function updateValue(
  editor: HTMLElement,
  state: EditorState,
  setValue: EditorProps["setValue"],
  value: string,
  selection?: SourceSelection,
) {
  const before = state.editSnapshot ?? {
    value: state.renderedValue ?? "",
    selection: captureSelection(editor),
  };
  state.editSnapshot = null;

  if (!state.composing) {
    renderSource(editor, value, syntaxSpans(value));
    state.renderedValue = value;
  }

  if (selection) restoreSelection(editor, selection);

  if (before.value !== value) {
    pushEdit(state.undo, { before, after: captureState(editor) });
    // TODO: retain abandoned redo branches if action tree history navigation is added
    state.redo.length = 0;
  }

  setValue(value);
}

function handleKeyDown(
  editor: HTMLElement,
  state: EditorState,
  setValue: EditorProps["setValue"],
  event: KeyboardEvent,
) {
  if (state.composing || event.isComposing || event.altKey || !(event.metaKey || event.ctrlKey)) {
    return;
  }

  const key = event.key.toLowerCase();
  const isUndoKey = key === "z" && !event.shiftKey && (event.metaKey || event.ctrlKey);
  const isRedoKey =
    (key === "z" && event.shiftKey && (event.metaKey || event.ctrlKey)) ||
    (key === "y" && event.ctrlKey && !event.shiftKey);
  if (!isUndoKey && !isRedoKey) return;

  event.preventDefault();
  restoreHistory(editor, state, setValue, isRedoKey);
}

function restoreHistory(
  editor: HTMLElement,
  state: EditorState,
  setValue: EditorProps["setValue"],
  isRedo: boolean,
) {
  const edit = (isRedo ? state.redo : state.undo).pop();
  if (!edit) return;

  pushEdit(isRedo ? state.undo : state.redo, edit);
  const snapshot = isRedo ? edit.after : edit.before;
  state.editSnapshot = null;

  renderSource(editor, snapshot.value, syntaxSpans(snapshot.value));
  state.renderedValue = snapshot.value;
  if (snapshot.selection) restoreSelection(editor, snapshot.selection);

  setValue(snapshot.value);
}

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

interface EditorSnapshot {
  value: string;
  selection: SourceSelection | null;
}

// TODO: suboptimal memory wise,
// it can hold an operation to apply instead
interface EditorEdit {
  before: EditorSnapshot;
  after: EditorSnapshot;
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

function handleClipboard(
  editor: HTMLDivElement,
  state: EditorState,
  event: ClipboardEvent,
  setValue: EditorProps["setValue"],
): void {
  const saved = captureSelection(editor);
  if (!event.clipboardData || !saved) return;

  if (event.type === "paste") {
    event.preventDefault();
    const text = event.clipboardData.getData("text/plain").replace(/\r\n|[\r\n]/g, " ");
    if (text) replaceSelection(editor, state, saved, text, setValue);
    return;
  }

  if (saved.anchor === saved.focus) return;

  const start = Math.min(saved.anchor, saved.focus);
  const end = Math.max(saved.anchor, saved.focus);
  const selectedContent = (editor.textContent ?? "").slice(start, end);
  event.clipboardData.setData("text/plain", selectedContent);
  event.preventDefault();

  if (event.type === "cut") replaceSelection(editor, state, saved, "", setValue);
}

function replaceSelection(
  editor: HTMLDivElement,
  state: EditorState,
  saved: SourceSelection,
  text: string,
  setValue: EditorProps["setValue"],
): void {
  const source = editor.textContent ?? "";
  const start = Math.min(saved.anchor, saved.focus);
  const end = Math.max(saved.anchor, saved.focus);
  const value = source.slice(0, start) + text + source.slice(end);
  const caret = start + text.length;
  updateValue(editor, state, setValue, value, { anchor: caret, focus: caret });
}

function captureState(editor: HTMLElement): EditorSnapshot {
  return { value: editor.textContent ?? "", selection: captureSelection(editor) };
}

const EDITS_LIMIT = 100;

function pushEdit(edits: EditorEdit[], e: EditorEdit): EditorEdit[] {
  while (edits.length >= EDITS_LIMIT) {
    edits.shift();
  }

  edits.push(e);
  return edits;
}
