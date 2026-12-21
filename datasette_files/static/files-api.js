// Older Datasette releases only expose the base URL via the plugin asset path.
const pluginPath = new URL(import.meta.url).pathname.match(/^(.*\/)-\/static-plugins\//);
export const filesUrl = (window.datasetteRecentContext?.base || pluginPath?.[1] || "/") + "-/files";

// Datasette uses the browser's same-origin headers for CSRF protection.
export async function postJSON(url, body) {
  const response = await fetch(url, {
    method: "POST",
    mode: "same-origin",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const result = await response.json().catch(() => null);
  if (!response.ok || !result || result.ok === false) {
    throw new Error(result?.errors?.[0] || result?.error || `Request failed (${response.status})`);
  }
  return result;
}

export async function loadFolders() {
  const response = await fetch(filesUrl + "/folders.json");
  if (!response.ok) throw new Error(`Could not load folders (${response.status})`);
  return response.json();
}

// Populate the same two controls in the upload widget and in the row editor.
export function uploadOptions(data, folderSelect, sourceSelect, currentFolderId) {
  const destinations = data.folders.filter(folder =>
    folder.can_upload && (!folder.legacy_slug || data.upload_sources.includes(folder.legacy_slug))
  );
  if (!destinations.length) return "You cannot upload to any folders.";
  if (!data.upload_sources.length) return "Uploads are disabled because there is no writable storage source.";
  if (data.default_source && !data.upload_sources.includes(data.default_source)) {
    return "Uploads are disabled because the default storage source is unavailable.";
  }

  folderSelect.required = true;
  folderSelect.replaceChildren(new Option("Choose a folder", ""));
  for (const folder of destinations) {
    folderSelect.add(new Option(folder.name, folder.id));
  }
  const preferred = currentFolderId || data.personal_folder_id;
  folderSelect.value = destinations.some(folder => folder.id === preferred) ? preferred : "";

  sourceSelect.replaceChildren();
  sourceSelect.add(new Option("Choose a storage source", ""));
  for (const slug of data.upload_sources) sourceSelect.add(new Option(slug, slug));
  function updateSource() {
    const folder = destinations.find(item => item.id === folderSelect.value);
    const chooseSource = !folder?.legacy_slug && !data.default_source && data.upload_sources.length > 1;
    sourceSelect.required = chooseSource;
    sourceSelect.disabled = !chooseSource;
    sourceSelect.closest("label").hidden = !chooseSource;
  }
  folderSelect.onchange = updateSource;
  updateSource();
  return null;
}

export function uploadDestination(folderSelect, sourceSelect) {
  if (!folderSelect.reportValidity() || !sourceSelect.reportValidity()) return null;
  const destination = { folder_id: folderSelect.value };
  if (!sourceSelect.disabled) destination.source_slug = sourceSelect.value;
  return destination;
}

export async function uploadFile(file, destination, onProgress, legacySource) {
  const uploadUrl = filesUrl + "/upload" + (legacySource ? "/" + encodeURIComponent(legacySource) : "");
  const prepared = await postJSON(uploadUrl + "/-/prepare", {
    filename: file.name,
    content_type: file.type || "application/octet-stream",
    size: file.size,
    ...destination,
  });
  const formData = new FormData();
  for (const [key, value] of Object.entries(prepared.upload_fields || {})) {
    formData.append(key, value);
  }
  formData.append("file", file);
  await new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open(prepared.upload_method || "POST", prepared.upload_url);
    for (const [key, value] of Object.entries(prepared.upload_headers || {})) {
      xhr.setRequestHeader(key, value);
    }
    if (onProgress) {
      xhr.upload.onprogress = event => {
        if (event.lengthComputable && event.total) onProgress(event.loaded / event.total);
      };
    }
    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        resolve();
      } else {
        let message;
        try { message = JSON.parse(xhr.responseText).errors?.[0]; } catch {}
        reject(new Error(message || `Upload failed (${xhr.status})`));
      }
    };
    xhr.onerror = () => reject(new Error("Network error during upload"));
    xhr.onabort = () => reject(new Error("Upload interrupted"));
    xhr.send(formData);
  });
  const completed = await postJSON(prepared.complete_url || uploadUrl + "/-/complete", {
    upload_token: prepared.upload_token,
  });
  return completed.file;
}
