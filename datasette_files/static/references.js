// Use Datasette's URLs verbatim, including any base path and encoded row keys.
function link(url, text) {
  const anchor = document.createElement("a");
  anchor.href = url;
  if (anchor.origin !== location.origin) throw new Error("Invalid reference URL");
  anchor.textContent = text;
  return anchor;
}

function columnSuffix(column) {
  return column == null ? "" : ` (${column})`;
}

function tableReferences(table) {
  const group = document.createElement("div");
  const heading = document.createElement("h3");
  heading.append(
    link(table.database_url, table.database),
    " / ",
    link(table.table_url, table.table)
  );
  const rows = document.createElement("ul");
  rows.className = "m2m-items";

  for (const { pk, label, column, url } of table.references) {
    const item = document.createElement("li");
    const row = link(url, pk);
    row.className = "m2m-item";
    if (label != null && label !== "") {
      const name = document.createElement("span");
      name.textContent = label;
      row.append(" ", name);
    }
    row.append(columnSuffix(column));
    item.append(row);
    rows.append(item);
  }
  for (const { column, url } of table.more) {
    const item = document.createElement("li");
    const more = link(url, "View all" + columnSuffix(column));
    more.setAttribute("aria-label", `${more.textContent} in ${table.database} / ${table.table}`);
    item.append(more);
    rows.append(item);
  }
  group.append(heading, rows);
  return group;
}

const section = document.querySelector(".dsf-references");
const results = section.querySelector(".dsf-reference-tables");
const status = section.querySelector("[role=status]");
const url = status.querySelector("a").href;
const retry = section.querySelector("button");

async function loadReferences() {
  retry.disabled = true;
  status.textContent = "Looking for references…";
  results.setAttribute("aria-busy", "true");
  try {
    const response = await fetch(url, { mode: "same-origin" });
    if (!response.ok) throw new Error("Could not load references");
    const { tables, incomplete } = await response.json();
    const matches = tables.filter(table => table.references.length);
    results.replaceChildren(...matches.map(tableReferences));
    if (incomplete) {
      status.textContent = "Some tables could not be checked. References may be incomplete.";
    } else if (!matches.length) {
      status.textContent = "No visible rows reference this file.";
    } else {
      status.textContent = `References found in ${matches.length} table${matches.length === 1 ? "" : "s"}.`;
      status.classList.add("context-text");
    }
    retry.hidden = !incomplete;
  } catch {
    status.textContent = "Could not load references.";
    retry.hidden = false;
  } finally {
    results.removeAttribute("aria-busy");
    retry.disabled = false;
  }
}

retry.addEventListener("click", loadReferences);
loadReferences();
