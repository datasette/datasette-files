import { postJSON } from "./files-api.js";

for (const trigger of document.querySelectorAll("[data-open^='dsf-']")) {
  const dialog = document.getElementById(trigger.dataset.open);
  const form = dialog.querySelector("form");
  const error = dialog.querySelector("[role=alert]");
  const folder = form.elements.namedItem("folder_id");
  function nameDestination() {
    if (!folder) return;
    dialog.querySelector("[data-folder-name]").textContent =
      folder.value ? folder.selectedOptions[0].textContent : "the destination folder";
  }
  folder?.addEventListener("change", nameDestination);
  trigger.addEventListener("click", () => {
    error.hidden = true;
    form.reset();
    nameDestination();
    dialog.showModal();
    form.elements.namedItem("name")?.select();
  });
  dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
  form.addEventListener("submit", async event => {
    event.preventDefault();
    const button = form.querySelector("button[type=submit]");
    if (!button || button.disabled) return;
    const data = Object.fromEntries(new FormData(form));
    if (folder) data.expected_folder_id = JSON.parse(form.dataset.expected);
    error.hidden = true;
    button.disabled = true;
    try {
      const response = await postJSON(form.action, data);
      if (folder && response.file.filename) {
        // Keep the stable file URL unless moving removed our access.
        location.reload();
        return;
      }
      const destination = new URL(form.dataset.index, location.href);
      destination.searchParams.set("folder_id", folder ? data.folder_id : response.folder.id);
      location.assign(destination);
    } catch (err) {
      error.textContent = err.message;
      error.hidden = false;
      button.disabled = false;
    }
  });
}
