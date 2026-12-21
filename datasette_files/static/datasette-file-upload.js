import { filesUrl, loadFolders, uploadDestination, uploadFile, uploadOptions } from "./files-api.js";

// <datasette-file-upload> web component
// Drag-and-drop multi-file upload area with progress bars.
// Uses the prepare/upload/complete API flow.

const _FILE_ICON_STYLES = {
  CSV:  { badge: '#2E7D32', bg: '#EEF7EE', stroke: '#7AB87E', fold: '#C4E0C5' },
  PDF:  { badge: '#E05050', bg: '#FDF0EE', stroke: '#D4837A', fold: '#F5C4C0' },
  JSON: { badge: '#F59E0B', bg: '#FFFBEB', stroke: '#D4A34A', fold: '#FDE68A' },
  XLS:  { badge: '#1D6F42', bg: '#EDF5F0', stroke: '#6DA88A', fold: '#B7DAC5' },
  XLSX: { badge: '#1D6F42', bg: '#EDF5F0', stroke: '#6DA88A', fold: '#B7DAC5' },
  DOC:  { badge: '#2B579A', bg: '#EEF1F7', stroke: '#7B8FB8', fold: '#BDC9E0' },
  DOCX: { badge: '#2B579A', bg: '#EEF1F7', stroke: '#7B8FB8', fold: '#BDC9E0' },
  ZIP:  { badge: '#7C3AED', bg: '#F3EEFF', stroke: '#A78BDB', fold: '#D4BFFA' },
  GZ:   { badge: '#7C3AED', bg: '#F3EEFF', stroke: '#A78BDB', fold: '#D4BFFA' },
  MP4:  { badge: '#DC2626', bg: '#FEF2F2', stroke: '#D48A8A', fold: '#FECACA' },
  MOV:  { badge: '#DC2626', bg: '#FEF2F2', stroke: '#D48A8A', fold: '#FECACA' },
  MP3:  { badge: '#9333EA', bg: '#FAF5FF', stroke: '#B48AD8', fold: '#DDD6FE' },
  WAV:  { badge: '#9333EA', bg: '#FAF5FF', stroke: '#B48AD8', fold: '#DDD6FE' },
};
const _TEXT_EXTS = new Set(['TXT', 'MD', 'RST', 'LOG']);
const _DEFAULT_STYLE = { badge: '#6B7280', bg: '#F9FAFB', stroke: '#9CA3AF', fold: '#E5E7EB' };
const _TEXT_STYLE = { badge: '#6B7280', bg: '#F3F4F6', stroke: '#9CA3AF', fold: '#D1D5DB' };

function _getIconStyle(filename, contentType) {
  const suffix = filename.includes('.') ? filename.split('.').pop().toUpperCase() : '?';
  const ext = /^[A-Z0-9]{1,8}$/.test(suffix) ? suffix : '?';
  if (contentType === 'text/csv') return { ext: 'CSV', ..._FILE_ICON_STYLES.CSV };
  if (contentType === 'application/pdf') return { ext: 'PDF', ..._FILE_ICON_STYLES.PDF };
  if (contentType === 'application/json') return { ext, ..._FILE_ICON_STYLES.JSON };
  if (_FILE_ICON_STYLES[ext]) return { ext, ..._FILE_ICON_STYLES[ext] };
  if (_TEXT_EXTS.has(ext) || (contentType && contentType.startsWith('text/')))
    return { ext, ..._TEXT_STYLE };
  return { ext, ..._DEFAULT_STYLE };
}

function _makeIconSvg(style, size = 48) {
  const h = Math.round(size * 40 / 60);
  return `<svg width="${size}" height="${h}" viewBox="-2 -2 410 310">
  <rect x="4" y="4" width="400" height="300" rx="12" fill="#00000008"/>
  <path d="M0,12 Q0,0 12,0 L340,0 L400,60 L400,288 Q400,300 388,300 L12,300 Q0,300 0,288 Z" fill="${style.bg}" stroke="${style.stroke}" stroke-width="2"/>
  <path d="M340,0 L340,48 Q340,60 352,60 L400,60" fill="${style.fold}" stroke="${style.stroke}" stroke-width="2"/>
  <rect x="100" y="110" width="200" height="80" rx="10" fill="${style.badge}"/>
  <text x="200" y="150" text-anchor="middle" font-family="system-ui,sans-serif" font-size="36" font-weight="500" fill="#FFF" dominant-baseline="central">${style.ext}</text>
</svg>`;
}

function _formatSize(bytes) {
  if (bytes == null) return '';
  if (bytes < 1024) return bytes + ' B';
  const kb = bytes / 1024;
  if (kb < 1024) return kb.toFixed(1) + ' KB';
  const mb = kb / 1024;
  if (mb < 1024) return mb.toFixed(1) + ' MB';
  return (mb / 1024).toFixed(1) + ' GB';
}

class DatasetteFileUpload extends HTMLElement {
  connectedCallback() {
    this._source = this.getAttribute('source');
    this._files = []; // {file, status, progress, error, fileId}
    this._uploading = false;
    this._thumbUrls = new WeakMap(); // file -> cached object URL
    this._render();
    this._loadDestinations();
  }

  disconnectedCallback() {
    for (const { file } of this._files) this._releaseThumbnail(file);
  }

  _releaseThumbnail(file) {
    const url = this._thumbUrls.get(file);
    if (url) URL.revokeObjectURL(url);
    this._thumbUrls.delete(file);
  }

  async _loadDestinations() {
    this._folder = this.querySelector(".folder-select");
    this._storage = this.querySelector(".source-select");
    const notice = this.querySelector(".dsf-notice");
    const controls = this.querySelector(".dsf-upload-controls");
    if (this._source) {
      // Legacy source-specific pages retain their original destination.
      this.querySelector(".dsf-upload-options").hidden = true;
      controls.hidden = false;
      return;
    }
    try {
      const data = await loadFolders();
      const error = uploadOptions(data, this._folder, this._storage, this.getAttribute("folder-id"));
      if (error) throw new Error(error);
      if (!this.hasAttribute("warning-shown") && data.warning) {
        notice.textContent = data.warning;
        notice.hidden = false;
      }
      controls.hidden = false;
    } catch (err) {
      notice.textContent = err.message;
      notice.hidden = false;
    }
  }

  _render() {
    this.innerHTML = `
      <style>
        .dsf-upload-controls [hidden] { display: none; }
        .dsf-upload-options {
          display: flex;
          align-items: center;
          flex-wrap: wrap;
          gap: .5rem 1rem;
          margin-bottom: .75rem;
        }
        .dsf-upload-options label:not([hidden]) {
          display: flex;
          align-items: center;
          gap: .5rem;
          min-width: 0;
          white-space: nowrap;
        }
        .dsf-upload-options .select-wrapper {
          --filter-accent: var(--accent, #1a56db);
          width: auto;
        }
        .dsf-upload-area {
          border: 2px dashed #CBD5E1;
          border-radius: 8px;
          padding: 24px;
          text-align: center;
          cursor: pointer;
          transition: border-color 0.15s, background 0.15s;
          margin-bottom: 12px;
        }
        .dsf-upload-area.dragover {
          border-color: #3B82F6;
          background: #EFF6FF;
        }
        .dsf-upload-area p {
          margin: 0 0 8px;
          color: #64748B;
          font-size: 0.95em;
        }
        .dsf-upload-area .dsf-browse-link {
          background: transparent;
          padding: 0;
          border: none;
          font: inherit;
          color: #1a56db;
          text-decoration: underline;
          cursor: pointer;
        }
        .dsf-file-list {
          list-style: none;
          padding: 0;
          margin: 0 0 12px;
        }
        .dsf-file-item {
          display: flex;
          align-items: center;
          gap: 10px;
          padding: 8px 0;
          border-bottom: 1px solid #F1F5F9;
        }
        .dsf-file-item:last-child { border-bottom: none; }
        .dsf-file-icon { flex-shrink: 0; }
        .dsf-file-icon img {
          width: 48px;
          height: 32px;
          object-fit: contain;
          border-radius: 3px;
        }
        .dsf-file-details {
          flex: 1;
          min-width: 0;
        }
        .dsf-file-name {
          display: block;
          font-size: 0.9em;
          white-space: nowrap;
          overflow: hidden;
          text-overflow: ellipsis;
        }
        .dsf-file-meta {
          display: block;
          font-size: 0.8em;
          color: #94A3B8;
        }
        .dsf-file-remove {
          background: none;
          border: none;
          color: #94A3B8;
          cursor: pointer;
          font-size: 1.2em;
          padding: 0 4px;
        }
        .dsf-file-remove:hover { color: #EF4444; }
        .dsf-progress-bar {
          width: 100%;
          height: 4px;
          background: #E2E8F0;
          border-radius: 2px;
          margin-top: 4px;
          overflow: hidden;
        }
        .dsf-progress-fill {
          height: 100%;
          background: #3B82F6;
          border-radius: 2px;
          transition: width 0.2s;
        }
        .dsf-progress-fill.done { background: #22C55E; }
        .dsf-progress-fill.error { background: #EF4444; }
        .dsf-file-status {
          font-size: 0.8em;
          margin-top: 2px;
        }
        .dsf-file-status.error { color: #EF4444; }
        .dsf-file-status.done { color: #22C55E; }
        .dsf-upload-btn {
          padding: 8px 20px;
          background: #3B82F6;
          color: white;
          border: none;
          border-radius: 6px;
          font-size: 0.95em;
          cursor: pointer;
        }
        .dsf-upload-btn:hover { background: #2563EB; }
        .dsf-upload-btn:disabled {
          background: #94A3B8;
          cursor: not-allowed;
        }
        .dsf-upload-actions {
          display: flex;
          gap: 8px;
          align-items: center;
        }
      </style>
      <p hidden class="dsf-notice message-warning" role="alert"></p>
      <div hidden class="dsf-upload-controls">
      <div class="dsf-upload-options">
        <label>Upload to <span class="select-wrapper"><select class="folder-select" name="folder_id"></select></span></label>
        <label hidden>Storage <span class="select-wrapper"><select class="source-select" name="source_slug"></select></span></label>
      </div>
      <div class="dsf-upload-area">
        <p>Drag and drop files here, or <button type="button" class="dsf-browse-link">browse</button></p>
        <input type="file" multiple style="display:none">
      </div>
      <ul class="dsf-file-list"></ul>
      <div class="dsf-upload-actions" style="display:none">
        <button type="button" class="dsf-upload-btn">Upload</button>
      </div>
      </div>
    `;

    const dropArea = this.querySelector('.dsf-upload-area');
    const fileInput = this.querySelector('input[type="file"]');
    const browseLink = this.querySelector('.dsf-browse-link');
    const uploadBtn = this.querySelector('.dsf-upload-btn');

    // Drag and drop
    dropArea.addEventListener('dragover', (e) => {
      e.preventDefault();
      dropArea.classList.add('dragover');
    });
    dropArea.addEventListener('dragleave', () => {
      dropArea.classList.remove('dragover');
    });
    dropArea.addEventListener('drop', (e) => {
      e.preventDefault();
      dropArea.classList.remove('dragover');
      this._addFiles(e.dataTransfer.files);
    });

    // Click to browse
    browseLink.addEventListener('click', () => fileInput.click());
    dropArea.addEventListener('click', (e) => {
      if (e.target === dropArea || e.target.tagName === 'P') fileInput.click();
    });

    fileInput.addEventListener('change', () => {
      this._addFiles(fileInput.files);
      fileInput.value = '';
    });

    uploadBtn.addEventListener('click', () => this._uploadAll());
  }

  _addFiles(fileList) {
    if (this._uploading) return;
    for (const file of fileList) {
      this._files.push({
        file,
        status: 'pending',
        progress: 0,
        error: null,
        fileId: null,
      });
    }
    this._renderFileList();
    this.dispatchEvent(new Event("selectionchange"));
  }

  get pendingCount() {
    return this._files.filter(entry => entry.status === "pending").length;
  }

  _renderFileList() {
    const list = this.querySelector('.dsf-file-list');
    const actions = this.querySelector('.dsf-upload-actions');
    const btn = this.querySelector('.dsf-upload-btn');

    list.innerHTML = '';

    for (let i = 0; i < this._files.length; i++) {
      const entry = this._files[i];
      const li = document.createElement('li');
      li.className = 'dsf-file-item';

      // Icon/thumbnail
      const iconDiv = document.createElement('div');
      iconDiv.className = 'dsf-file-icon';
      const isImage = entry.file.type && entry.file.type.startsWith('image/');
      if (isImage) {
        const img = document.createElement('img');
        if (!this._thumbUrls.has(entry.file)) {
          this._thumbUrls.set(entry.file, URL.createObjectURL(entry.file));
        }
        img.src = this._thumbUrls.get(entry.file);
        img.alt = entry.file.name;
        iconDiv.appendChild(img);
      } else {
        const style = _getIconStyle(entry.file.name, entry.file.type);
        iconDiv.innerHTML = _makeIconSvg(style, 48);
      }
      li.appendChild(iconDiv);

      // Details
      const details = document.createElement('div');
      details.className = 'dsf-file-details';

      const name = document.createElement('span');
      name.className = 'dsf-file-name';
      name.textContent = entry.file.name;
      details.appendChild(name);

      const meta = document.createElement('span');
      meta.className = 'dsf-file-meta';
      meta.textContent = _formatSize(entry.file.size);
      details.appendChild(meta);

      // Progress bar
      if (entry.status === 'uploading' || entry.status === 'done' || entry.status === 'error') {
        const bar = document.createElement('div');
        bar.className = 'dsf-progress-bar';
        const fill = document.createElement('div');
        fill.className = 'dsf-progress-fill';
        if (entry.status === 'done') fill.classList.add('done');
        if (entry.status === 'error') fill.classList.add('error');
        fill.style.width = entry.progress + '%';
        bar.appendChild(fill);
        details.appendChild(bar);
      }

      // Status text
      if (entry.status === 'done') {
        const st = document.createElement('span');
        st.className = 'dsf-file-status done';
        st.textContent = 'Uploaded';
        details.appendChild(st);
      } else if (entry.status === 'error') {
        const st = document.createElement('span');
        st.className = 'dsf-file-status error';
        st.textContent = entry.error || 'Upload failed';
        details.appendChild(st);
      }

      li.appendChild(details);

      // Remove button (only for pending files)
      if (!this._uploading && entry.status === 'pending') {
        const removeBtn = document.createElement('button');
        removeBtn.type = 'button';
        removeBtn.className = 'dsf-file-remove';
        removeBtn.innerHTML = '&times;';
        removeBtn.title = 'Remove';
        removeBtn.addEventListener('click', () => {
          this._releaseThumbnail(entry.file);
          this._files.splice(i, 1);
          this._renderFileList();
          this.dispatchEvent(new Event("selectionchange"));
        });
        li.appendChild(removeBtn);
      }

      list.appendChild(li);
    }

    if (this.hasAttribute("manual")) return;
    if (this.pendingCount && !this._uploading) {
      actions.style.display = 'flex';
      btn.textContent = this.pendingCount === 1 ? 'Upload' : 'Upload all';
      btn.disabled = false;
    } else if (this._uploading) {
      actions.style.display = 'flex';
      btn.textContent = 'Uploading...';
      btn.disabled = true;
    } else {
      actions.style.display = 'none';
    }
  }

  // A containing dialog can own the submit button and use the completed
  // file IDs directly, without navigating away to the upload batch.
  async upload() {
    if (this._uploading || !this.pendingCount) return;
    const destination = this._source ? {} : uploadDestination(this._folder, this._storage);
    if (!destination) return;
    const chooseStorage = !this._storage.disabled;
    this._folder.disabled = this._storage.disabled = true;
    this._uploading = true;
    const pending = this._files.filter(f => f.status === 'pending');
    this._renderFileList();
    const random = crypto.getRandomValues(new Uint8Array(16));
    destination.batch_key = Array.from(random, n => n.toString(16).padStart(2, "0")).join("");
    let batchId;

    for (const entry of pending) {
      entry.status = 'uploading';
      entry.progress = 0;
      this._renderFileList();

      try {
        entry.progress = 10;
        const uploaded = await uploadFile(entry.file, destination, progress => {
          entry.progress = 20 + Math.round(progress * 65);
          this._renderFileList();
        }, this._source);
        entry.status = 'done';
        entry.progress = 100;
        entry.fileId = uploaded.id;
        batchId = uploaded.batch_id;
        this._renderFileList();

      } catch (err) {
        entry.status = 'error';
        entry.progress = 100;
        entry.error = err.message;
        this._renderFileList();
      }
    }

    this._uploading = false;
    this._folder.disabled = false;
    this._storage.disabled = !chooseStorage;
    this._renderFileList();

    const ids = pending.filter(entry => entry.status === "done").map(entry => entry.fileId);
    return { ids, batchId, failed: pending.length - ids.length };
  }

  async _uploadAll() {
    const result = await this.upload();
    if (!result) return;
    const { ids, batchId } = result;
    const count = ids.length;
    if (!count) return;
    const rowSearch = this.dataset.rowSearch;
    const batchQuery = "batch_id=" + encodeURIComponent(batchId);
    const url = rowSearch ? rowSearch + "&" + batchQuery + "#review-rows" : filesUrl + "/search?" + batchQuery;
    if (this._files.every(entry => entry.status === "done")) {
      if ((count > 1 || rowSearch) && batchId) location.assign(url);
      else location.reload();
    } else if (batchId) {
      // Keep failures visible while giving the user access to successful uploads.
      const link = document.createElement("a");
      link.href = url;
      link.textContent = `${rowSearch ? "Review" : "View"} ${count} uploaded file${count === 1 ? "" : "s"}`;
      this.append(link);
    }
  }
}

if (!customElements.get('datasette-file-upload')) {
  customElements.define('datasette-file-upload', DatasetteFileUpload);
}
