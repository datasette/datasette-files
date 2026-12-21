import { filesUrl, postJSON } from "./files-api.js";

function fileCount(count) {
  return count.toLocaleString() + (count === 1 ? " file" : " files");
}

export function setupBulkMove(trigger, selection, clearSelection) {
  const dialog = document.querySelector("#dsf-bulk-move");
  const modal = dialog.closest("datasette-modal");
  const form = dialog.querySelector("form");
  const folder = form.elements.folder_id;
  const submit = form.querySelector("[type=submit]");
  const cancel = form.querySelector("[data-close]");
  const count = dialog.querySelector(".modal-meta");
  const sample = dialog.querySelector(".dsf-move-sample");
  const options = dialog.querySelector("[data-options]");
  const status = dialog.querySelector("[role=status]");
  const error = dialog.querySelector("[role=alert]");
  const already = dialog.querySelector("#dsf-already-here");
  let prepared, pending;

  function showSample({ ids, sample: files }) {
    // Keep the order of mixed selections and give every icon a visible name.
    const showNames = files.some(file => !file.has_thumbnail);
    sample.replaceChildren();
    sample.classList.toggle("dsf-move-list", showNames);
    for (const { id, filename } of files) {
      const img = new Image();
      img.alt = showNames ? "" : filename;
      img.title = filename;
      img.src = filesUrl + "/" + encodeURIComponent(id) + "/thumbnail";
      sample.append(img);
      if (showNames) {
        const name = document.createElement("bdi");
        name.textContent = filename;
        sample.append(name);
      }
    }
    if (ids.length > files.length) {
      const more = document.createElement("span");
      more.textContent = "+" + (ids.length - files.length).toLocaleString();
      sample.append(more);
    }
  }

  function updateDestination() {
    const destination = prepared.destinations.find(d => d.id === folder.value);
    const unchanged = destination?.already_here || 0;
    already.hidden = !unchanged;
    already.textContent = unchanged ? fileCount(unchanged) +
      (unchanged === 1 ? " is" : " are") + " already in this folder." : "";
    submit.disabled = !destination;
    submit.textContent = "Move " + fileCount(prepared.ids.length - unchanged);
  }

  function showError(err) {
    status.textContent = "";
    error.textContent = err.message;
    error.hidden = false;
    cancel.focus();
  }

  folder.addEventListener("change", updateDestination);
  cancel.addEventListener("click", () => {
    if (modal.requestClose) modal.requestClose("cancel");
    else dialog.close();
  });
  dialog.addEventListener("cancel", event => {
    if (cancel.disabled) event.preventDefault();
  });
  dialog.addEventListener("close", () => {
    if (!dialog.open) pending = prepared = null;
  });
  trigger.addEventListener("click", async () => {
    if (dialog.open) return;
    prepared = null;
    count.hidden = options.hidden = error.hidden = true;
    cancel.textContent = "Cancel";
    submit.hidden = false;
    submit.disabled = true;
    submit.textContent = "Move files";
    status.textContent = "Checking selected files…";
    if (modal.show) modal.show({ returnFocusTo: trigger, initialFocus: cancel });
    else dialog.showModal();

    // Cancel and reopen may race an earlier prepare response.
    const request = pending = postJSON(form.action + "/prepare", { selection: selection() });
    try {
      const result = await request;
      if (pending !== request || !dialog.open) return;
      count.textContent = fileCount(result.ids.length);
      count.hidden = false;
      if (!result.destinations.length) {
        status.textContent = "No other folders are available for these files. You can create a folder in Files if you have permission.";
        cancel.textContent = "Close";
        submit.hidden = true;
        return;
      }
      prepared = result;
      showSample(result);
      folder.replaceChildren(new Option("Choose a folder", ""),
        ...result.destinations.map(d => new Option(d.name, d.id)));
      status.textContent = "";
      options.hidden = false;
      updateDestination();
      folder.focus();
    } catch (err) {
      if (pending !== request || !dialog.open) return;
      showError(err);
      cancel.textContent = "Close";
      submit.hidden = true;
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    if (!prepared || submit.disabled || !folder.value) return;
    const folderId = folder.value;
    modal.busy = true;
    submit.disabled = cancel.disabled = folder.disabled = true;
    submit.textContent = "Moving…";
    error.hidden = true;
    try {
      await postJSON(form.action, {
        ids: prepared.ids, snapshot: prepared.snapshot, folder_id: folderId, notify: true,
      });
      clearSelection();
      const destination = new URL(form.dataset.index, location.href);
      destination.searchParams.set("folder_id", folderId);
      location.assign(destination);
    } catch (err) {
      modal.busy = false;
      cancel.disabled = folder.disabled = false;
      updateDestination();
      showError(err);
    }
  });
}
