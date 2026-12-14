import { Show, createEffect, createSignal, onSettled } from "solid-js";
import type { QuerySyntaxErrorLoc } from "@/client/query";

import { useHotkey } from "@/modules/hotkeys";
import { appHotkeys } from "@/modules/keymap";
import { removeQueryNode } from "@/modules/queryRemoval";
import {
  parseQuerySyntax,
  queryTargetAt,
  scanQuery,
  type QuerySourceRange,
} from "@/modules/querySyntax";

interface CloseControl {
  expression: string;
  left: number;
  top: number;
}

interface EditorProps {
  value: string;
  setValue: (value: string) => void;
  setInputRef: (input: HTMLElement) => void;
  label: string;
  placeholder: string;
  syntaxErrors?: readonly QuerySyntaxErrorLoc[];
}

interface EditorState {
  virtualSelection: HTMLElement | null;
  onTargetChange: (target: HTMLElement | null) => void;
  renderedValue: string | undefined;
  composing: boolean;
  editSnapshot: EditorSnapshot | null;
  undo: EditorEdit[];
  redo: EditorEdit[];
  syntaxErrors: readonly QuerySyntaxErrorLoc[];
}

export default function Editor(props: EditorProps) {
  let editor!: HTMLDivElement;
  let surface!: HTMLDivElement;
  const [closeControl, setCloseControl] = createSignal<CloseControl | null>(null);

  function updateTarget(target: HTMLElement | null) {
    if (!target) {
      setCloseControl(null);
      return;
    }

    const bounds = target.getBoundingClientRect();
    const origin = surface.getBoundingClientRect();
    // The design places an 18px control immediately above the highlight\'s right edge.
    const controlSize = 18;
    setCloseControl({
      expression: target.textContent ?? "",
      left: bounds.right - origin.left - controlSize,
      top: bounds.top - origin.top - controlSize,
    });
  }

  const state: EditorState = {
    virtualSelection: null,
    onTargetChange: updateTarget,
    renderedValue: undefined,
    composing: false,
    editSnapshot: null,
    undo: [],
    redo: [],
    syntaxErrors: [],
  };

  useHotkey(
    appHotkeys.queryRemove,
    () => {
      if (state.composing || editor.ownerDocument.activeElement !== editor) return;
      removeActiveNode(editor, state, props.setValue);
    },
    {
      ignoreInputs: false,
      preventDefault: true,
      get target() {
        return editor;
      },
    },
  );

  const selectionChanged = () => highlightSelection(editor, state);

  onSettled(() => {
    // caret position change using mouse or arrows
    editor.ownerDocument.addEventListener("selectionchange", selectionChanged);
    return () => editor.ownerDocument.removeEventListener("selectionchange", selectionChanged);
  });

  createEffect(
    () => ({ value: props.value, syntaxErrors: props.syntaxErrors ?? [] }),
    ({ value, syntaxErrors }) => {
      const changed =
        state.syntaxErrors !== syntaxErrors &&
        (state.syntaxErrors.length > 0 || syntaxErrors.length > 0);
      state.syntaxErrors = syntaxErrors;
      syncValue(editor, state, value);
      if (changed && !state.composing) renderSource(editor, state, value, syntaxSpans(value));
    },
  );

  return (
    <div ref={surface} class="relative flex min-w-0 flex-1">
      <div
        ref={(element) => {
          editor = element;
          props.setInputRef(element);
        }}
        contenteditable="plaintext-only"
        role="textbox"
        aria-label={props.label}
        aria-invalid={String(!!props.syntaxErrors?.length) as "true" | "false"}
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
        onBlur={() => highlightSource(editor, state, null, null)}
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
        class="max-h-full min-w-0 flex-1 overflow-auto bg-transparent font-mono text-13 leading-24 whitespace-pre text-gray-11 outline-none! empty:before:pointer-events-none empty:before:text-gray-11 empty:before:content-[attr(data-placeholder)]"
        spellcheck="false"
      />
      <Show when={closeControl()}>
        {(control) => (
          <button
            type="button"
            aria-label={`Remove expression ${control().expression}`}
            class="z-10 flex size-ds-18 items-center justify-center rounded-2 bg-transparent text-text-secondary outline-dark-ring"
            style={{
              position: "absolute",
              left: `${control().left}px`,
              top: `${control().top}px`,
            }}
            onPointerDown={(event) => event.preventDefault()}
            onClick={() => removeActiveNode(editor, state, props.setValue)}
          >
            <svg aria-hidden="true" width="10" height="10">
              <use href="/icons.svg#close" />
            </svg>
          </button>
        )}
      </Show>
    </div>
  );
}

function removeActiveNode(
  editor: HTMLElement,
  state: EditorState,
  setValue: EditorProps["setValue"],
) {
  if (state.composing || !state.virtualSelection) return;

  const saved = captureSelection(editor);
  if (!saved || saved.anchor !== saved.focus) return;

  const source = editor.textContent ?? "";
  const target = queryTargetAt(parseQuerySyntax(source), saved.focus);
  if (
    !target ||
    state.virtualSelection.dataset.selectedStart !== String(target.start) ||
    state.virtualSelection.dataset.selectedEnd !== String(target.end)
  )
    return;

  const result = removeQueryNode(source, target);
  if (!result) return;

  state.editSnapshot = captureState(editor);
  editor.focus();
  updateValue(editor, state, setValue, result.query, {
    anchor: result.caret,
    focus: result.caret,
  });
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

  renderSource(editor, state, value, syntaxSpans(value));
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
    renderSource(editor, state, value, syntaxSpans(value));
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
  if (state.composing || event.isComposing || event.altKey) return;

  if (!event.metaKey && !event.ctrlKey) {
    const saved = captureSelection(editor);
    if (!saved) return;

    const source = editor.textContent ?? "";
    if (event.key === "Backspace" || event.key === "Delete") {
      handleDeletion(editor, event, saved, source, state, setValue);
      return;
    }

    const pair = getMatchingSurround(event.key);
    if (!pair) return;

    // only handle pairs when all brackets are valid
    if (saved.anchor === saved.focus) {
      if (!hasMatchingDelimiters(source)) return;

      const caret = saved.focus;
      if (
        event.key === pair[1] &&
        source[caret] === event.key &&
        (pair[0] !== pair[1] ||
          // a quote can be skipped only at a literal end, not at an opening or escaped quote
          scanQuery(source).some(
            (token) => token.kind === "literal" && token.start < caret && token.end === caret + 1,
          ))
      ) {
        // matching pair, just move the caret
        event.preventDefault();
        restoreSelection(editor, { anchor: caret + 1, focus: caret + 1 });
        return;
      }

      // closer with no matching character ahead keeps native insertion.
      if (event.key !== pair[0]) return;

      // complete an open bracket
      event.preventDefault();
      state.editSnapshot = captureState(editor);
      updateValue(
        editor,
        state,
        setValue,
        source.slice(0, caret) + pair[0] + pair[1] + source.slice(caret),
        { anchor: caret + 1, focus: caret + 1 },
      );
      return;
    }

    // a brackets pair surrounds selected text
    event.preventDefault();
    const start = Math.min(saved.anchor, saved.focus);
    const end = Math.max(saved.anchor, saved.focus);
    const value =
      source.slice(0, start) + pair[0] + source.slice(start, end) + pair[1] + source.slice(end);
    state.editSnapshot = captureState(editor);
    updateValue(editor, state, setValue, value, {
      anchor: saved.anchor + 1,
      focus: saved.focus + 1,
    });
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

function handleDeletion(
  editor: HTMLElement,
  event: KeyboardEvent,
  saved: SourceSelection,
  source: string,
  state: EditorState,
  setValue: EditorProps["setValue"],
) {
  // visual text deletion, default behaviour
  if (saved.anchor !== saved.focus) return;

  const caret = saved.focus;
  // deletes both brackets only when inside e.g. (|)
  const pair = getMatchingSurround(source[caret - 1] ?? "");
  if (
    !pair ||
    source[caret - 1] !== pair[0] ||
    source[caret] !== pair[1] ||
    !hasMatchingDelimiters(source)
  )
    return;

  if (
    pair[0] === pair[1] &&
    // the caret must be not just in between quotes,
    // but it must be a valid single empty literal
    !scanQuery(source).some(
      (token) => token.kind === "literal" && token.start === caret - 1 && token.end === caret + 1,
    )
  )
    return;

  event.preventDefault();
  state.editSnapshot = captureState(editor);
  updateValue(editor, state, setValue, source.slice(0, caret - 1) + source.slice(caret + 1), {
    anchor: caret - 1,
    focus: caret - 1,
  });
}

function hasMatchingDelimiters(source: string): boolean {
  const stack: string[] = [];
  let quote: string | null = null;

  for (let i = 0; i < source.length; i++) {
    const char = source[i];
    if (quote) {
      // escaped quotes do not close strings, skip the next symbol
      if (char === "\\") i++;
      else if (char === quote) quote = null;
      continue;
    }

    if (char === '"' || char === "'") quote = char;
    else if (char === "(") stack.push(")");
    else if (char === "{") stack.push("}");
    else if (char === "[") stack.push("]");
    else if ((char === ")" || char === "}" || char === "]") && stack.pop() !== char) return false;
  }

  return quote === null && stack.length === 0;
}

function getMatchingSurround(key: string): readonly [string, string] | null {
  switch (key) {
    case "(":
    case ")":
      return ["(", ")"];
    case "{":
    case "}":
      return ["{", "}"];
    case '"':
    case "'":
      return [key, key];
    default:
      return null;
  }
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

  renderSource(editor, state, snapshot.value, syntaxSpans(snapshot.value));
  state.renderedValue = snapshot.value;
  if (snapshot.selection) restoreSelection(editor, snapshot.selection);

  setValue(snapshot.value);
}

export interface EditorSpan extends QuerySourceRange {
  role?: "key" | "operator" | "value" | "and" | "or" | "group-open" | "group-close";
  class?: string;
}

function syntaxSpans(query: string): EditorSpan[] {
  const syntax = parseQuerySyntax(query);
  const pending = [...syntax.roots];
  const spans: EditorSpan[] = [];
  for (const region of syntax.regions) {
    if (region.kind === "timeRange") spans.push({ ...region, class: TIME_REGION_CLASS });
  }

  while (pending.length) {
    const node = pending.pop()!;
    if (node.kind === "comparison") {
      spans.push(
        { ...node.key, role: "key", class: KEY_SPAN_CLASS },
        { ...node.operator, role: "operator" },
        { ...node.value, role: "value", class: VALUE_SPAN_CLASS },
      );
    } else if (node.kind === "group") {
      // draw group open/close nodes in a designated spans
      // in order to handle its highlight
      spans.push({ ...node.open, role: "group-open" }, { ...node.close, role: "group-close" });
      pending.push(node.expression);
    } else {
      if (node.operator) spans.push({ ...node.operator, role: node.kind });
      pending.push(node.left, node.right);
    }
  }

  spans.sort((left, right) => left.start - right.start);
  return spans;
}

function renderSource(
  root: HTMLElement,
  state: EditorState,
  value: string,
  spans: EditorSpan[],
): void {
  state.virtualSelection = null;
  state.onTargetChange(null);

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
    if (span.role) element.dataset.queryRole = span.role;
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
  markSyntaxErrors(root, value, state.syntaxErrors);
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

function markSyntaxErrors(
  root: HTMLElement,
  source: string,
  errors: readonly QuerySyntaxErrorLoc[],
) {
  const marked = new Set<number>();
  for (const error of errors) {
    const offset = locationOffset(source, error.line, error.col);
    if (marked.has(offset)) continue;

    marked.add(offset);
    const start = sourcePosition(root, offset);
    const char = String.fromCodePoint(source.codePointAt(offset) ?? 0);
    const end = sourcePosition(root, Math.min(source.length, offset + char.length));

    const range = root.ownerDocument.createRange();
    range.setStart(start.node, start.offset);
    range.setEnd(end.node, end.offset);
    const mark = root.ownerDocument.createElement("span");
    mark.dataset.queryError = "";
    mark.title = error.msg;
    mark.append(range.extractContents());
    range.insertNode(mark);
  }
}

export function focusEditorLocation(root: HTMLElement, line: number, col: number) {
  const source = root.textContent ?? "";
  const offset = locationOffset(source, line, col);
  root.focus();
  const char = String.fromCodePoint(source.codePointAt(offset) ?? 0);
  const end = offset + char.length;
  restoreSelection(root, { anchor: offset, focus: Math.min(end, source.length) });
  const position = sourcePosition(root, offset);
  position.node.parentElement?.scrollIntoView?.({ block: "nearest", inline: "nearest" });
}

// expects 1-based line and column
function locationOffset(source: string, line: number, col: number) {
  const lines = source.split("\n");
  let offset = lines.slice(0, line - 1).join("\n").length;

  // next line starts with \n, it's +1 offset
  if (line > 1) offset += 1;
  let bytes = 0;

  for (const char of lines[line - 1] ?? "") {
    if (bytes >= col - 1) break;
    bytes += new TextEncoder().encode(char).length;
    offset += char.length;
  }
  return Math.min(offset, source.length);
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

function highlightSelection(editor: HTMLDivElement, state: EditorState) {
  if (editor.ownerDocument.activeElement !== editor || state.composing) return;

  const saved = captureSelection(editor);
  if (saved && saved.anchor === saved.focus) {
    // no selected text, flat caret position,
    // virtual highlight is applicable
    const node = queryTargetAt(parseQuerySyntax(editor.textContent ?? ""), saved.focus);
    highlightSource(editor, state, node, saved);
  } else {
    // selected text, clear virtual highlight
    highlightSource(editor, state, null, saved);
  }
}

const VIRTUAL_SELECTION_CLASS =
  "inline-block rounded-2 bg-dark-accent py-ds-2 align-top leading-20";
const TIME_REGION_CLASS = "text-dark-ring";
const KEY_SPAN_CLASS = "text-dark-accent-foreground";
const VALUE_SPAN_CLASS = "text-gray-12";

function highlightSource(
  root: HTMLElement,
  // state is passed only to manage highlight
  state: EditorState,
  target: QuerySourceRange | null,
  selection: SourceSelection | null,
): void {
  if (state.virtualSelection && !root.contains(state.virtualSelection)) {
    state.virtualSelection = null;
  }
  const previous = state.virtualSelection;
  if (
    target &&
    previous &&
    previous.dataset.selectedStart === String(target.start) &&
    previous.dataset.selectedEnd === String(target.end)
  )
    return;

  if (!target && !previous) return;

  const saved = selection ?? captureSelection(root);
  // clean previous highlight
  if (previous) previous.replaceWith(...previous.childNodes);
  state.virtualSelection = null;

  if (target) {
    const start = highlightBoundary(root, target.start);
    const end = highlightBoundary(root, target.end);
    const range = root.ownerDocument.createRange();
    range.setStart(start.node, start.offset);
    range.setEnd(end.node, end.offset);
    const highlight = root.ownerDocument.createElement("span");
    highlight.dataset.selectedStart = String(target.start);
    highlight.dataset.selectedEnd = String(target.end);
    highlight.className = VIRTUAL_SELECTION_CLASS;
    highlight.append(range.extractContents());
    range.insertNode(highlight);
    state.virtualSelection = highlight;
  }

  if (saved) restoreSelection(root, saved);

  state.onTargetChange(state.virtualSelection);
}

function highlightBoundary(root: HTMLElement, offset: number): { node: Node; offset: number } {
  let position = sourcePosition(root, offset);

  while (position.node !== root) {
    const node = position.node;
    const length =
      node.nodeType === Node.TEXT_NODE ? node.textContent!.length : node.childNodes.length;
    if (position.offset !== 0 && position.offset !== length) break;

    const parent = node.parentNode!;
    const index = Array.prototype.indexOf.call(parent.childNodes, node);
    position = { node: parent, offset: index + (position.offset === 0 ? 0 : 1) };
  }
  return position;
}
