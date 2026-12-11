
(() => {
  const live = document.querySelector("[data-ptr-live]");
  const count = document.getElementById("ptr-tasks-count");
  if (!live && !count) return;
  let lastFragment;
  async function update() {
    const url = live?.dataset.ptrLive || "/internal/ptr-tasks/count";
    try {
      const response = await fetch(url, {cache: "no-store", redirect: "error"});
      if (!response.ok) return;
      const html = await response.text();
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
      if (!live || html === lastFragment) return;
      // Wait until keyboard/form interaction ends before replacing controls.
      if (live.contains(document.activeElement) &&
          document.activeElement.matches("input, button, select, textarea, a")) return;
      const expanded = new Set(Array.from(live.querySelectorAll("details[open][id]"), node => node.id));
      for (const detail of template.content.querySelectorAll("details[id]")) {
        detail.open = expanded.has(detail.id);
      }
      const focusID = live.contains(document.activeElement) && document.activeElement.id;
      live.replaceChildren(template.content);
      if (focusID) document.getElementById(focusID)?.focus({preventScroll: true});
      lastFragment = html;
    } catch {
      // Keep the last known view during an offline interval.
    } finally {
      setTimeout(update, document.hidden ? 30000 : 5000);
    }
  }
  update();
})();

