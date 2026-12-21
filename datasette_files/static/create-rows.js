import { postJSON } from "./files-api.js";

const dialog = document.querySelector("#dsf-create-rows");
const modal = dialog.closest("datasette-modal");
const find = selector => dialog.querySelector(selector);
const form = find("form");
const inputs = form.elements;
const database = inputs.database;
const table = inputs.table;
const tableName = inputs.new_table;
const fixedTarget = dialog.hasAttribute("data-add-table");
const unavailableTarget = "This table is no longer available for adding files. Return to the table and check your permissions and file columns.";
const mappings = find("#dsf-rows-mappings");
const review = find("#dsf-rows-preview");
const count = find(".modal-meta");
const preview = find("[type=submit]");
const create = find("#dsf-rows-create");
const back = find("#dsf-rows-back");
const cancel = find("#dsf-rows-cancel");
const viewTable = find(".modal-footer a");
const status = find("[role=status]");
const progress = find("progress");
const error = find("[role=alert]");
const warnings = find("#dsf-rows-warnings");

let ids, destinations, fields, approved, duplicates;
let operation;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function input(tag, label) {
  const control = element(tag);
  control.setAttribute("aria-label", label);
  control.required = true;
  return control;
}

function message(text) {
  error.textContent = text;
  error.hidden = !text;
  if (text) error.scrollIntoView({ block: "nearest" });
}

function showWarnings(messages) {
  warnings.replaceChildren(...Array.from(new Set(messages), text => element("li", text)));
  warnings.hidden = !warnings.childElementCount;
}

function showStep(step) {
  form.hidden = preview.hidden = step !== "configure";
  review.hidden = back.hidden = create.hidden = step !== "preview";
  viewTable.hidden = step !== "done";
  cancel.textContent = step === "done" || step === "unavailable" ? "Close" : "Cancel";
  message("");
  status.textContent = "";
  showWarnings([]);
  find(".modal-body").scrollTop = 0;
}

// Closing a read-only step invalidates its pending response. Once the write
// starts, keep the dialog open until the server reports its outcome.
function busy(active, writing = false) {
  find("fieldset").disabled = preview.disabled = back.disabled = create.disabled = active;
  if (modal?.show) modal.busy = writing;
  else dialog.setAttribute("aria-busy", String(writing));
  cancel.disabled = writing;
  if (!active) {
    operation = null;
    progress.hidden = true;
  }
}

async function request(action, body) {
  const current = operation;
  const data = await postJSON(dialog.dataset.api + action, body);
  if (current !== operation || !dialog.open) throw new Error("Dialog closed");
  return data;
}

async function run(text, task) {
  if (operation) return;
  const current = operation = {};
  busy(true);
  message("");
  status.textContent = text;
  status.scrollIntoView({ block: "nearest" });
  try {
    await task();
  } catch (err) {
    if (current === operation) {
      status.textContent = "";
      message(err.message);
    }
  } finally {
    if (current === operation) {
      busy(false);
      if (!review.hidden && approved?.inserted === 0) create.disabled = true;
    }
  }
}

function destination() {
  return destinations[database.selectedIndex];
}

function existingTable() {
  return destination().tables.find(item => item.name === table.value);
}

function populateFields(select, placeholder) {
  select.replaceChildren(new Option(placeholder, ""));
  const groups = new Map();
  for (const field of fields.values()) {
    if (field.key === "file_id" || field.key === "constant") continue;
    const group = field.extractor === "exif" ? "EXIF" : field.extractor || "File details";
    if (!groups.has(group)) {
      const options = element("optgroup");
      options.label = group + (field.external ? " · external" : "");
      groups.set(group, options);
      select.append(options);
    }
    groups.get(group).append(new Option(field.label, field.key));
  }
}

function updateConsent() {
  const external = new Set();
  const metadata = find("#dsf-metadata-notice");
  let includesLocation = false;
  let extracting = false;
  for (const row of mappings.children) {
    const field = fields.get(row.dataset.key);
    if (field?.extractor) extracting = true;
    if (field && /latitude|longitude|gps|location/i.test(field.key)) includesLocation = true;
    if (field?.external) external.add(field.extractor || field.label);
  }
  metadata.hidden = !extracting;
  metadata.textContent = includesLocation ?
    "Location data selected. Anyone who can read this table may see GPS coordinates, even if they cannot open the files." :
    "Anyone who can read this table may see extracted values, even if they cannot open the files.";
  const checkbox = inputs.external;
  checkbox.checked = false;
  checkbox.required = !!external.size;
  checkbox.parentElement.hidden = !external.size;
  checkbox.nextElementSibling.textContent = "I agree to let " + [...external].join(", ") +
    " send file data to external services during preview and row creation.";
}

function addMapping(key, column) {
  const existing = existingTable();
  const row = element("div", null, "dsf-map");
  const source = element("div");
  const target = element("div");
  const note = element("p", null, "dsf-map-note");
  const file = key === "file_id";
  const name = input("input", file ? "File column name" : "Column name");
  name.value = file ? "file" : key === "constant" ? "" : key;
  name.placeholder = "Column name";
  row.dataset.key = key;
  row.append(source, target);

  if (file) {
    source.append(element("span", "File ID", "dsf-fixed"));
  } else {
    const choose = input("select", "File field");
    populateFields(choose, "Choose a field");
    choose.add(new Option("Constant value", "constant"));
    choose.value = key;
    const constant = input("input", "Constant value");
    constant.placeholder = "Value for every row";
    constant.maxLength = 4096;
    source.className = "select-wrapper";
    source.append(choose, constant);
    const remove = element("button", "×", "dsf-remove");
    remove.type = "button";
    remove.setAttribute("aria-label", "Remove mapping");
    remove.addEventListener("click", () => {
      row.remove();
      updateConsent();
      inputs.add.focus();
    });
    row.append(remove);
    function changeField() {
      if (!name.value || name.value === row.dataset.key) {
        name.value = choose.value === "constant" ? "" : choose.value;
      }
      row.dataset.key = choose.value;
      constant.disabled = constant.hidden = choose.value !== "constant";
      const selected = fields.get(choose.value);
      note.textContent = selected?.description || "";
      note.hidden = !note.textContent;
      updateConsent();
    }
    choose.addEventListener("change", changeField);
    changeField();
  }

  if (existing) {
    const select = input("select", file ? "File column" : "Existing column");
    const candidates = existing.columns.filter(c => Boolean(c.file) === file);
    select.add(new Option("Choose a column", ""));
    for (const c of candidates) {
      const detail = c.file ? "file" : c.type;
      select.add(new Option(c.name + (detail ? " · " + detail : "") + (c.required ? " *" : ""), c.name));
    }
    const add = new Option("New column…", "");
    if (existing.can_alter) select.add(add);
    const match = column || candidates.find(c => c.name === name.value) || (file && candidates[0]);
    if (match) select.value = match.name;
    else if (existing.can_alter) add.selected = true;
    if (file) {
      for (let i = 2; existing.columns.some(c => c.name.toLowerCase() === name.value); i++) {
        name.value = "file_" + i;
      }
    }
    function changeColumn() {
      const adding = select.selectedOptions[0] === add;
      select.required = !adding;
      name.disabled = name.hidden = !adding;
    }
    select.addEventListener("change", changeColumn);
    changeColumn();
    target.className = "select-wrapper";
    target.append(select);
  }
  target.append(name);
  note.hidden = !note.textContent;
  row.append(note);
  row.readMapping = () => {
    const column = name.disabled ? target.querySelector("select").value : name.value.trim();
    const mapping = { key: row.dataset.key, column };
    if (mapping.key === "constant") mapping.value = source.querySelector("input").value;
    return mapping;
  };
  mappings.append(row);
  updateConsent();
  return row;
}

function changeTable(useSuggestions = true) {
  const existing = existingTable();
  tableName.disabled = tableName.parentElement.hidden = !!existing;
  const hint = find("#dsf-rows-target-note");
  const reset = find("#dsf-reset-mappings");
  reset.hidden = true;
  mappings.replaceChildren();
  const suggestions = useSuggestions ? (existing?.mappings || []) : [];
  const previousFile = suggestions.find(pair => pair.key === "file_id");
  const file = existing?.columns.find(column => column.file && column.required) ||
    existing?.columns.find(column => column.file && column.name === previousFile?.column) ||
    existing?.columns.find(column => column.file);
  addMapping("file_id", file);
  if (!existing) {
    hint.textContent = "Each file becomes one row with an automatic integer primary key named id.";
    if (fields.has("filename")) addMapping("filename");
  } else {
    const used = new Set();
    const mapped = new Set();
    for (const pair of suggestions) {
      if (pair.key === "file_id") continue;
      const column = existing.columns.find(c => c.name === pair.column);
      if (!column || column.file || (pair.key !== "constant" && !fields.has(pair.key))) continue;
      addMapping(pair.key, column);
      used.add(pair.key);
      mapped.add(column.name);
    }
    const notes = [];
    if (mapped.size || (previousFile && existing.mapping_source === "saved")) {
      notes.push(existing.mapping_source === "saved" ?
        "Using this table’s shared default mappings." : "Suggested mappings match the column names.");
      if (used.has("constant")) notes.push("Enter new values for constants.");
      reset.hidden = false;
    }
    if (existing.columns.some(c => c.required)) notes.push("Columns marked * require a value.");
    if (existing.can_alter) notes.push("You can also add new columns.");
    hint.textContent = notes.join(" ");
    for (const column of existing.columns) {
      if (!column.required || column.file || mapped.has(column.name)) continue;
      const match = fields.get(column.name);
      addMapping(match && !match.extractor && !used.has(match.key) && match.key !== "file_id" ? match.key : "", column);
    }
  }
  updateConsent();
}

function changeDatabase() {
  const db = destination();
  table.replaceChildren();
  if (db.can_create) table.add(new Option("New table…", ""));
  for (const target of db.tables) table.add(new Option(target.name, target.name));
  // An empty option represents a new table, with its own required name input.
  table.required = !db.can_create;
  let suggestion = "files";
  for (let i = 2; db.tables.some(item => item.name.toLowerCase() === suggestion); i++) {
    suggestion = "files_" + i;
  }
  tableName.value = suggestion;
  changeTable();
}

function configuration() {
  const existing = existingTable();
  if (fixedTarget && !existing) throw new Error(unavailableTarget);
  const name = existing ? existing.name : tableName.value.trim();
  if (!name) throw new Error("Enter a table name.");
  const selected = Array.from(mappings.children, row => row.readMapping());
  const used = new Set();
  const keys = new Set();
  if (!existing) used.add("id");
  for (const { key, column } of selected) {
    if (!column) throw new Error("Enter a name for each column.");
    if (keys.has(key) && key !== "constant") throw new Error("Choose each file field only once.");
    keys.add(key);
    if (used.has(column.toLowerCase())) throw new Error("Column “" + column + "” is already in use.");
    used.add(column.toLowerCase());
  }
  for (const c of existing?.columns || []) {
    if (c.required && !used.has(c.name.toLowerCase())) {
      throw new Error("Choose a value for the required column “" + c.name + "”.");
    }
  }
  return {
    ids,
    target: { database: destination().name, table: name, new: !existing },
    mappings: selected,
    skip_duplicates: inputs.skip_duplicates.checked,
    ...(inputs.external.required && inputs.external.checked ? { external: true } : {}),
  };
}

function localURL(value) {
  const url = new URL(value, location.href);
  if (url.origin !== location.origin) throw new Error("Invalid table or thumbnail URL.");
  return url.href;
}

function rowCount(n) {
  return n + (n === 1 ? " row" : " rows");
}

function renderPreview(payload, result) {
  const output = review.querySelector("table");
  output.replaceChildren();
  const header = output.createTHead().insertRow();
  for (const label of ["File", ...payload.mappings.map(mapping => mapping.column)]) {
    const th = element("th", label);
    th.scope = "col";
    header.append(th);
  }
  const body = output.createTBody();
  for (const file of result.preview) {
    const row = body.insertRow();
    const cell = row.insertCell();
    if (file.thumbnail_url) {
      const img = element("img");
      img.src = localURL(file.thumbnail_url);
      img.alt = "";
      img.onerror = () => img.remove();
      cell.append(img);
    }
    cell.append(file.filename);
    if (payload.skip_duplicates && duplicates.has(file.id)) {
      row.className = "dsf-skipped";
      cell.append(" (skipped)");
    }
    for (const [i, value] of file.values.entries()) {
      const td = row.insertCell();
      td.dataset.column = payload.mappings[i].column;
      if (value == null) td.className = "dsf-null";
      td.textContent = value ?? "NULL";
    }
  }
  const heading = review.querySelector("h3");
  heading.textContent = (payload.target.new ? "New table" : "Existing table") + " · " +
    payload.target.database + " / " + payload.target.table;
  const shown = result.preview.length;
  review.querySelector(".dsf-scroll").hidden = !shown;
  review.querySelector(".dsf-hint").textContent =
    rowCount(result.inserted) + " to insert · " + result.skipped + " skipped" +
    (shown && shown < ids.length ? " · Previewing " + shown + " of " + ids.length + " files" : "");
  create.textContent = result.inserted ? "Create " + rowCount(result.inserted) : "No rows to create";
  showStep("preview");
  showWarnings(result.warnings);
  heading.focus();
}

function focusConfiguration() {
  (fixedTarget ? mappings.querySelector("select") : database).focus();
}

function configure() {
  approved = null;
  showStep("configure");
  focusConfiguration();
}

database.addEventListener("change", changeDatabase);
table.addEventListener("change", () => changeTable());
find("#dsf-reset-mappings").addEventListener("click", () => {
  changeTable(false);
  mappings.querySelector("select")?.focus();
});
inputs.add.addEventListener("change", () => {
  if (!inputs.add.value) return;
  const row = addMapping(inputs.add.value);
  inputs.add.value = "";
  row.querySelector("select").focus();
});
find("#dsf-add-constant").addEventListener("click", () => {
  addMapping("constant").querySelector("input").focus();
});
back.addEventListener("click", configure);
cancel.addEventListener("click", () => {
  if (modal?.requestClose) modal.requestClose("cancel");
  else dialog.close();
});
dialog.addEventListener("cancel", event => {
  if (cancel.disabled) event.preventDefault();
});
dialog.addEventListener("close", () => {
  if (dialog.open) return;
  busy(false);
  approved = null;
});

form.addEventListener("submit", event => {
  event.preventDefault();
  if (form.hidden || operation) return;
  let payload;
  try {
    payload = configuration();
  } catch (err) {
    message(err.message);
    return;
  }
  run("Preparing preview…", async () => {
    const result = await request("preview", payload);
    duplicates = new Set(result.duplicate_ids);
    approved = {
      payload, inserted: result.inserted,
      processed: new Set(result.preview.map(file => file.id)), warnings: result.warnings,
    };
    renderPreview(payload, result);
  });
});

create.addEventListener("click", () => {
  if (!approved || !approved.inserted) return;
  const { payload } = approved;
  run("Preparing rows…", async () => {
    const keys = [...new Set(payload.mappings.map(mapping => mapping.key)
      .filter(key => fields.get(key)?.extractor))];
    const pending = ids.filter(id =>
      !approved.processed.has(id) && (!payload.skip_duplicates || !duplicates.has(id))
    );
    const notices = [...approved.warnings];
    if (keys.length && pending.length) {
      progress.max = pending.length;
      progress.value = 0;
      progress.hidden = false;
      progress.scrollIntoView({ block: "nearest" });
      for (let i = 0; i < pending.length; i += 10) {
        status.textContent = "Extracting metadata · " + i + " of " + pending.length + " files";
        const chunk = pending.slice(i, i + 10);
        const batch = await request("metadata", {
          ids: chunk, keys, ...(payload.external ? { external: true } : {}),
        });
        notices.push(...batch.warnings);
        progress.value += chunk.length;
      }
    }
    busy(true, true);
    status.textContent = "Creating rows…";
    // A failed external provider may still have charged for the request.
    // Reuse only the results from preview and the progress batches.
    const result = await request("create", { ...payload, cache_only: true });
    viewTable.href = localURL(result.url);
    showStep("done");
    status.textContent = "Created " + rowCount(result.inserted) + " in " +
      payload.target.database + " / " + payload.target.table + "." +
      (result.skipped ? " Skipped " + result.skipped + (result.skipped === 1 ? " duplicate." : " duplicates.") : "");
    showWarnings([...notices, ...result.warnings]);
    viewTable.focus();
  });
});

window.dsfCreateRows = function (selection) {
  if (dialog.open) return;
  form.reset();
  count.hidden = true;
  approved = null;
  showStep("loading");
  if (modal?.show) modal.show({ returnFocusTo: document.activeElement, initialFocus: cancel });
  else dialog.showModal();
  return run("Checking selected files and available tables…", async () => {
    const prepared = await request("prepare", { selection });
    ids = prepared.ids;
    fields = new Map(prepared.fields.map(field => [field.key, field]));
    destinations = prepared.destinations.map(db => ({
      ...db,
      tables: db.tables.filter(t => t.can_alter || t.columns.some(column => column.file)),
    })).filter(db => db.can_create || db.tables.length);
    if (fixedTarget) {
      // Recheck the table and its saved file column after selection or upload.
      // Never substitute another table, even if the user can create tables.
      const db = destinations.find(item => item.name === dialog.dataset.addDatabase);
      const target = db?.tables.find(item => item.name === dialog.dataset.addTable &&
        item.mapping_source === "saved" && item.mappings.some(pair => pair.key === "file_id"));
      destinations = target ? [{ ...db, can_create: false, tables: [target] }] : [];
      database.disabled = table.disabled = true;
    }
    if (!ids.length || !destinations.length) {
      showStep("unavailable");
      status.textContent = !ids.length ? "No files are available in this selection." :
        fixedTarget ? unavailableTarget :
        "No table can accept these files. You need a writable table with a file column, or permission to create a table or add a column.";
      return;
    }
    count.textContent = ids.length + (ids.length === 1 ? " file" : " files");
    count.hidden = false;
    database.replaceChildren(...destinations.map(db => new Option(db.name, db.name)));
    populateFields(inputs.add, "+ Add field…");
    changeDatabase();
    configure();
  }).then(() => {
    if (dialog.open && !form.hidden) focusConfiguration();
  });
};
