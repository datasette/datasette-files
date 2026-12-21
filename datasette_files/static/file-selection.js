// A selection can be a list of IDs or a filter with explicit exclusions.
// The server turns either form into a permission-checked snapshot at preview time.
const bar = document.querySelector(".dsf-selection");
const page = bar.querySelector("[data-page]");
const all = bar.querySelector("[data-all]");
const clear = bar.querySelector("[data-clear]");
const status = bar.querySelector("[role=status]");
const create = bar.querySelector("[data-create]");
const files = [...document.querySelectorAll(".files-listing input[data-file-id]")];
const total = Number(bar.dataset.total);
const filter = {
  q: bar.dataset.query,
  source: bar.dataset.source,
  folder_id: bar.dataset.folder,
  batch_id: bar.dataset.batch,
};
const storageKey = "dsf-selection:" + JSON.stringify(filter);
let selectAll = Boolean(filter.batch_id);
let ids = new Set();

function restore() {
  // Only carry a selection across pagination links or back/forward navigation.
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey));
    if (saved && (saved.next === location.href || history.state?.dsfSelection === saved.id)) {
      selectAll = saved.all;
      ids = new Set(saved.ids);
    }
  } catch {} // Selection within the current page still works without storage.
  update();
}

function save(next) {
  try {
    const id = history.state?.dsfSelection || Date.now();
    history.replaceState({ ...history.state, dsfSelection: id }, "");
    sessionStorage.setItem(storageKey, JSON.stringify({ id, all: selectAll, ids: [...ids], next }));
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
  create.disabled = !count;
  status.textContent = count ? count + " selected" : "";
  save(null);
}

function toggle(box, checked) {
  if (selectAll === checked) ids.delete(box.dataset.fileId);
  else ids.add(box.dataset.fileId);
}

for (const box of files) {
  box.hidden = false;
  box.addEventListener("change", () => {
    toggle(box, box.checked);
    update();
  });
}
page.addEventListener("change", () => {
  for (const box of files) toggle(box, page.checked);
  update();
});
for (const button of [all, clear]) {
  button.addEventListener("click", () => {
    selectAll = button === all;
    ids.clear();
    update();
  });
}
for (const link of document.querySelectorAll(".dsf-pagination a")) {
  link.addEventListener("click", () => save(link.href));
}
create.addEventListener("click", () => {
  window.dsfCreateRows(selectAll ? { ...filter, all: true, exclude_ids: [...ids] } : { ids: [...ids] });
});
bar.hidden = false;
restore();
window.addEventListener("pageshow", event => {
  if (event.persisted) restore();
});
