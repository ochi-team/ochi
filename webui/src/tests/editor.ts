export function textPosition(root: HTMLElement, offset: number) {
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
  let remaining = offset;
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    if (remaining <= node.textContent!.length) return { node, offset: remaining };
    remaining -= node.textContent!.length;
  }
  return { node: root, offset: 0 };
}

export function selectSource(root: HTMLElement, anchor: number, focus = anchor) {
  const start = textPosition(root, anchor);
  const end = textPosition(root, focus);
  window.getSelection()!.setBaseAndExtent(start.node, start.offset, end.node, end.offset);
}
