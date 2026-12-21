import { setupBulkMove } from "./bulk-move.js";

// A selection can be a list of IDs or a filter with explicit exclusions.
// The server turns either form into a permission-checked snapshot at preview time.
const bar = document.querySelector(".dsf-selection");
const page = bar.querySelector("[data-page]");
const all = bar.querySelector("[data-all]");
const clear = bar.querySelector("[data-clear]");
const status = bar.querySelector("[role=status]");
const create = bar.querySelector("[data-create]");
const move = bar.querySelector("[data-move]");
const files = [...document.querySelectorAll(".files-listing input[data-file-id]")];
const total = Number(bar.dataset.total);
const filter = {
  q: bar.dataset.query,
  source: bar.dataset.source,
  folder_id: bar.dataset.folder,
  batch_id: bar.dataset.batch,
};
const storageKey = "dsf-selection:" + JSON.stringify(filter) + (bar.dataset.rowTarget || "");
let selectAll = Boolean(filter.batch_id);
let ids = new Set();
let anchor = null;
let selectionId = history.state?.dsfSelection || Date.now();

function restore() {
  // Only carry a selection across pagination links or back/forward navigation.
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey));
    if (saved && (saved.next === location.href || history.state?.dsfSelection === saved.id)) {
      // Keep the same selection when going back to a previous page.
      selectionId = saved.id;
      selectAll = saved.all;
      ids = new Set(saved.ids);
    }
  } catch {} // Selection within the current page still works without storage.
  update();
}

function save(next) {
  try {
    history.replaceState({ ...history.state, dsfSelection: selectionId }, "");
    sessionStorage.setItem(storageKey, JSON.stringify({ id: selectionId, all: selectAll, ids: [...ids], next }));
  } catch {}
}

function update() {
  for (const box of files) box.checked = selectAll !== ids.has(box.dataset.fileId);
  const onPage = files.filter(box => box.checked).length;
  const count = selectAll ? total - ids.size : ids.size;
  page.checked = onPage === files.length;
  page.indeterminate = !!onPage && !page.checked;
  page.nextElementSibling.textContent = total === files.length ? "Select all" : "Select page";
  all.hidden = total <= files.length || count === total;
  clear.hidden = !count;
  create.disabled = move.disabled = !count;
  status.textContent = count ? count + " selected" : "";
  save(null);
}

function toggle(box, checked) {
  if (selectAll === checked) ids.delete(box.dataset.fileId);
  else ids.add(box.dataset.fileId);
}

for (const [index, box] of files.entries()) {
  box.hidden = false;
  box.addEventListener("click", event => {
    // The browser has already toggled the clicked checkbox. Apply its new
    // state to the range, leaving selections outside the range untouched.
    const start = event.shiftKey && anchor !== null ? anchor : index;
    for (let i = Math.min(start, index); i <= Math.max(start, index); i++) {
      toggle(files[i], box.checked);
    }
    anchor = index;
    update();
  });
}
page.addEventListener("change", () => {
  anchor = null;
  for (const box of files) toggle(box, page.checked);
  update();
});
for (const button of [all, clear]) {
  button.addEventListener("click", () => {
    anchor = null;
    selectAll = button === all;
    ids.clear();
    update();
  });
}
for (const link of document.querySelectorAll(".dsf-pagination a")) {
  link.addEventListener("click", () => save(link.href));
}
function selection() {
  return selectAll ? { ...filter, all: true, exclude_ids: [...ids] } : { ids: [...ids] };
}
create.addEventListener("click", () => window.dsfCreateRows(selection()));
setupBulkMove(move, selection, () => clear.click());
bar.hidden = false;
restore();
// A new upload opens the mapping form once. Preview and insert stay explicit.
if (bar.dataset.rowTarget && filter.batch_id && location.hash === "#review-rows") {
  history.replaceState(history.state, "", location.pathname + location.search);
  create.click();
}
window.addEventListener("pageshow", event => {
  if (event.persisted) restore();
});
