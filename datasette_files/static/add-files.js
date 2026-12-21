import { filesUrl, postJSON } from "./files-api.js";

// Keep the original link for opening the library in another tab, and for
// choosing existing files when the actor cannot upload to any folder.
for (const link of document.querySelectorAll(".actions-menu-links a[href]")) {
  const url = new URL(link.href);
  if (url.origin !== location.origin || url.pathname !== filesUrl) continue;
  const database = url.searchParams.get("add_database");
  const table = url.searchParams.get("add_table");
  if (!database || !table) continue;
  link.setAttribute("aria-haspopup", "dialog");
  link.addEventListener("click", event => {
    if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    openDialog(link, { database, table, new: false });
  });
}

async function openDialog(link, target) {
  const modal = document.createElement("datasette-modal");
  modal.innerHTML = `
    <dialog class="datasette-modal" id="dsf-add-files" aria-labelledby="dsf-add-title">
      <div class="modal-header">
        <h2 class="modal-title" id="dsf-add-title">Add files</h2>
        <span class="modal-meta"></span>
      </div>
      <div class="modal-body">
        <p class="dsf-add-hint">Each file adds one row using the saved column mappings. Duplicate files are skipped.</p>
        <div role="status">Loading…</div>
        <p class="message-error" role="alert" hidden></p>
        <form hidden></form>
        <div class="dsf-upload"></div>
        <a>Choose existing files</a>
      </div>
      <div class="modal-footer">
        <button type="button" class="modal-btn modal-btn-ghost">Cancel</button>
        <button type="button" class="modal-btn modal-btn-primary" disabled>Upload files</button>
      </div>
    </dialog>`;
  const stylesheet = document.createElement("link");
  stylesheet.rel = "stylesheet";
  stylesheet.href = new URL("./add-files.css", import.meta.url);
  modal.append(stylesheet);
  const find = selector => modal.querySelector(selector);
  const dialog = find("dialog");
  const body = find(".modal-body");
  const status = find("[role=status]");
  const error = find("[role=alert]");
  const options = find("form");
  const library = find("a");
  const cancel = find(".modal-btn-ghost");
  const submit = find(".modal-btn-primary");
  const api = filesUrl + "/rows/-/";
  find(".modal-meta").textContent = target.database + " / " + target.table;
  library.href = link.href;
  document.body.append(modal);
  dialog.addEventListener("close", () => modal.remove());
  dialog.addEventListener("cancel", event => {
    if (cancel.disabled) event.preventDefault();
  });
  cancel.addEventListener("click", () => {
    if (modal.requestClose) modal.requestClose("cancel");
    else dialog.close();
  });
  if (modal.show) modal.show({ returnFocusTo: link, initialFocus: cancel });
  else dialog.showModal();

  function showError(message) {
    error.hidden = !message;
    error.textContent = message;
    body.scrollTop = 0;
  }

  let saved;
  try {
    [saved] = await Promise.all([
      postJSON(api + "mapping", { target }),
      import("./datasette-file-upload.js"),
    ]);
  } catch (err) {
    status.textContent = "";
    showError(err.message);
    library.textContent = "Open Files";
    return;
  }
  if (!dialog.open) return;
  status.textContent = "";
  const uploader = document.createElement("datasette-file-upload");
  uploader.setAttribute("manual", "");
  find(".dsf-upload").append(uploader);
  let uploaded;
  function updateButton() {
    const count = uploader.pendingCount;
    submit.disabled = !uploaded && !count;
    submit.textContent = uploaded ? "Add to table" :
      count ? "Upload " + count + (count === 1 ? " file" : " files") : "Upload files";
  }
  uploader.addEventListener("selectionchange", updateButton);

  // Constant values and permission to contact external services are never
  // part of the shared mapping. Collect them here only when needed.
  const constants = new Map();
  function addInput(text, type) {
    const label = document.createElement("label");
    const input = document.createElement("input");
    input.required = true;
    input.type = type;
    if (type === "checkbox") label.append(input, " " + text);
    else label.append(text, input);
    options.append(label);
    return input;
  }
  for (const pair of saved.mappings) {
    if (pair.key !== "constant") continue;
    const input = addInput(pair.column + " for each row", "text");
    input.maxLength = 4096;
    constants.set(pair.column, input);
  }
  const consent = saved.external.length
    ? addInput("Allow " + saved.external.join(", ") + " to send these files to external services.", "checkbox")
    : null;
  options.addEventListener("submit", event => {
    event.preventDefault();
    submit.click();
  });

  function busy(active) {
    modal.busy = active;
    dialog.setAttribute("aria-busy", String(active));
    cancel.disabled = body.inert = active;
    if (active) submit.disabled = true;
    else updateButton();
  }

  submit.addEventListener("click", async () => {
    if (submit.disabled || (uploaded && !options.reportValidity())) return;
    showError("");
    if (!uploaded) {
      // The widget validates the destination before starting the transfer.
      const transfer = uploader.upload();
      busy(true);
      submit.textContent = "Uploading…";
      try {
        const batch = await transfer;
        if (!batch) return;
        if (batch.failed) {
          showError(batch.failed + (batch.failed === 1 ? " upload failed." : " uploads failed.") +
            (batch.ids.length ? " Only successful uploads will be added." : ""));
        }
        if (!batch.ids.length) return;
        uploaded = batch.ids;
        status.textContent = uploaded.length + (uploaded.length === 1 ? " file uploaded." : " files uploaded.");
        dialog.classList.add("dsf-uploaded");
        options.hidden = !options.childElementCount;
        const review = new URL(filesUrl + "/search", location.href);
        review.search = new URL(link.href).search;
        review.searchParams.set("batch_id", batch.batchId);
        review.hash = "review-rows";
        library.href = review;
        library.textContent = "Review mappings";
        cancel.textContent = "Close";
      } catch (err) {
        showError(err.message);
      } finally {
        busy(false);
      }
      if (uploaded) (options.querySelector("input") || submit).focus();
      return;
    }

    const mappings = saved.mappings.map(pair => pair.key === "constant"
      ? { ...pair, value: constants.get(pair.column).value } : pair);
    busy(true);
    submit.textContent = "Adding rows…";
    try {
      await postJSON(api + "add", {
        ids: uploaded, target, mappings, external: consent?.checked === true,
      });
      location.reload();
    } catch (err) {
      busy(false);
      showError(err.message);
    }
  });
}
