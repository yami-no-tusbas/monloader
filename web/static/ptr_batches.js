
(() => {
  const live = document.querySelector("[data-ptr-live]");
  const count = document.getElementById("ptr-tasks-count");
  if (!live && !count) return;
  const pages = new URLSearchParams();
  let lastFragment, timer, generation = 0;
  live?.addEventListener("click", event => {
    const button = event.target.closest("[data-pager]");
    if (!button) return;
    pages.set(button.dataset.pager, button.dataset.page);
    update(true);
  });
  live?.addEventListener("toggle", event => {
    const group = event.target;
    const key = group.dataset.group;
    if (!key || !live.contains(group) || group.open === pages.has(key)) return;
    if (group.open) pages.set(key, "1");
    else pages.delete(key);
    update(true);
  }, true);

  async function update(interactive = false) {
    clearTimeout(timer);
    const current = ++generation;
    const url = live ? live.dataset.ptrLive + "?" + pages : "/internal/ptr-tasks/count";
    try {
      const response = await fetch(url, {cache: "no-store", redirect: "error"});
      if (!response.ok) return;
      const html = await response.text();
      if (current !== generation) return;
      const template = document.createElement("template");
      template.innerHTML = html;
      const summary = template.content.querySelector("[data-ptr-summary]");
      if (count && summary) {
        count.textContent = Number(summary.dataset.remaining) ? " (" + summary.dataset.remaining + ")" : "";
        if (Number(summary.dataset.unknown)) {
          count.title = summary.dataset.unknown + " awaiting reconciliation";
        } else {
          count.removeAttribute("title");
        }
      }
      if (!live || (!interactive && html === lastFragment)) return;
      // Wait until keyboard/form interaction ends before replacing controls.
      if (!interactive && live.contains(document.activeElement) &&
          document.activeElement.matches("input, button:not([data-pager]), select, textarea, a")) return;
      // Only keep page keys belonging to visible batches and tag groups.
      const visible = new Set(["batches"]);
      for (const batch of template.content.querySelectorAll("[data-ptr-batch]")) {
        visible.add("tags-" + batch.dataset.ptrBatch);
      }
      for (const group of template.content.querySelectorAll("[data-group]")) visible.add(group.dataset.group);
      for (const key of Array.from(pages.keys())) if (!visible.has(key)) pages.delete(key);
      const focusID = live.contains(document.activeElement) && document.activeElement.id;
      live.replaceChildren(template.content);
      if (focusID) document.getElementById(focusID)?.focus({preventScroll: true});
      lastFragment = html;
    } catch {
      // Keep the last known view during an offline interval.
    } finally {
      if (current === generation) timer = setTimeout(update, document.hidden ? 30000 : 5000);
    }
  }
  update();
})();

