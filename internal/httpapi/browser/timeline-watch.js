(() => {
  const results = document.getElementById('timeline-results');
  const params = new URLSearchParams(location.search);
  if (!results || !params.get('start') || !params.get('key') || !params.get('value')) return;
  const shared = document.body.hasAttribute('data-shared-timeline');

  const reportID = 'timeline-report-form';
  let report = document.getElementById(reportID);
  const selectionStatus = document.getElementById('timeline-report-selection');
  const selectionInput = 'input[type="checkbox"][name="row"]';
  const downloadButton = '.timeline-report-actions button[type="submit"]';
  let selectionInvalidated = false;
  document.addEventListener('submit', event => {
    if (selectionInvalidated && event.target === report) event.preventDefault();
  }, true);
  results.addEventListener('change', event => {
    if (!selectionInvalidated || !event.target.matches(selectionInput) || !event.target.checked) return;
    selectionInvalidated = false;
    selectionStatus.textContent = '';
    results.querySelector(downloadButton).disabled = false;
  });

  const search = document.getElementById('timeline-search-form');
  if (search && !shared) {
    // Keep the displayed filter in the report controls. Serialize live edits
    // only as part of the separate GET form's native submission.
    const fields = ['start', 'end', 'key', 'value'].map(name => [name, search.elements.namedItem(name)]);
    search.addEventListener('formdata', event => {
      for (const [name, field] of fields) event.formData.append(name, field.value);
    });
    for (const [, field] of fields) field.removeAttribute('name');
  }

  const url = location.pathname + location.search;
  const prefix = document.body.dataset.projectPrefix || '';
  const watchURL = shared ? url : prefix + '/timeline/watch' + location.search;
  const tokenHeader = 'Bog-Timeline-Watch';
  const revisionHeader = 'Bog-Timeline-Revision';
  const tokenPattern = prefix ? /^[A-Za-z0-9_-]{64}$/ : /^[0-9a-f]{32}$/;
  const navigation = performance.getEntriesByType('navigation')[0];
  let token = navigation?.serverTiming?.find(entry => entry.name === 'bog-timeline-watch')?.description ?? '';
  let revision = '0';
  let refreshPage = shared;

  // Format the raw preview and context as a simple grid.
  const useRawGrid = shared || !params.get('end');
  if (shared) restoreRawLines(results);
  if (useRawGrid) {
    const style = document.createElement('style');
    style.textContent = [
      '.timeline-raw-block { display: grid; grid-template-columns: 4.5rem minmax(0, 1fr); align-items: start; gap: .25rem; padding: .35rem .25rem; }',
      '.timeline-raw-label { font-weight: 600; }',
    ].join('\n');
    document.head.append(style);
    formatRawPreview(results);
  }

  const button = shared ? document.getElementById('timeline-watch-toggle') : document.createElement('button');
  const status = shared ? document.getElementById('timeline-watch-status') : document.createElement('span');
  if (!shared) {
    const controls = document.createElement('div');
    button.type = 'button';
    button.textContent = 'Watch';
    button.setAttribute('aria-pressed', 'false');
    status.setAttribute('role', 'status');
    controls.style.marginBottom = '0.75rem';
    status.style.marginLeft = '0.75em';
    controls.append(button, status);
    results.before(controls);
  }

  let session = null;
  let timer = null;

  function stop() {
    if (!session) return;
    clearTimeout(timer);
    timer = null;
    session.abort();
    session = null;
    button.textContent = 'Resume Watch';
    button.setAttribute('aria-pressed', 'false');
    status.textContent = 'Stopped';
  }

  function formatRawPreview(snapshot) {
    for (const table of snapshot.querySelectorAll('article > table.timeline-raw, [data-context-for] > table.timeline-raw')) {
      const preview = table.ownerDocument.createElement('div');
      preview.className = 'timeline-raw';
      preview.setAttribute('role', 'group');
      preview.setAttribute('aria-label', table.getAttribute('aria-label'));
      for (const row of table.rows) {
        const block = table.ownerDocument.createElement('div');
        const label = table.ownerDocument.createElement('span');
        block.className = 'timeline-raw-block';
        block.classList.toggle('timeline-context', row.classList.contains('timeline-context'));
        label.className = 'timeline-raw-label';
        label.textContent = row.cells[0].textContent;
        block.append(label);
        const content = table.ownerDocument.createElement('div');
        content.append(...row.cells[1].childNodes);
        block.append(content);
        preview.append(block);
      }
      table.replaceWith(preview);
    }
  }

  function restoreRawLines(snapshot) {
    const decoder = new TextDecoder('utf-8', {ignoreBOM: true});
    for (const line of snapshot.querySelectorAll('pre[data-raw-line]')) {
      const decoded = atob(line.dataset.rawLine.replaceAll('-', '+').replaceAll('_', '/'));
      const bytes = new Uint8Array(decoded.length);
      for (let i = 0; i < bytes.length; i++) bytes[i] = decoded.charCodeAt(i);
      line.textContent = decoder.decode(bytes);
    }
  }

  // A stable ID binds both the projected details and the exact Match text.
  // Keep those elements mounted when just the adjacent context has changed.
  function updateContext(old, incoming) {
    const previous = old.querySelector('.timeline-raw > tbody, div.timeline-raw');
    const next = incoming.querySelector('.timeline-raw > tbody, div.timeline-raw');
    if (!previous || !next) return false;
    const match = previous.querySelector(':scope > :not(.timeline-context)');
    const newMatch = next.querySelector(':scope > :not(.timeline-context)');
    if (!match || !newMatch || !match.isEqualNode(newMatch) ||
        !old.querySelector('details').isEqualNode(incoming.querySelector('details'))) return false;
    for (const direction of ['previousElementSibling', 'nextElementSibling']) {
      const existing = match[direction];
      const updated = newMatch[direction];
      if (existing?.isEqualNode(updated)) continue;
      if (existing && updated) existing.replaceWith(updated);
      else if (existing) existing.remove();
      else if (updated) {
        if (direction === 'previousElementSibling') match.before(updated);
        else match.after(updated);
      }
    }
    return true;
  }

  function reconcile(snapshot, refreshedReport) {
    if (shared) restoreRawLines(snapshot);
    if (useRawGrid) formatRawPreview(snapshot);
    const previous = Array.from(results.children);
    const rows = new Map();
    const contexts = new Map();
    const metadata = [];
    for (const child of previous) {
      if (child.localName === 'article') rows.set(child.dataset.rowId, child);
      else if (child.dataset.contextFor) contexts.set(child.dataset.contextFor, child);
      else metadata.push(child);
    }

    const tokens = new Map();
    for (const row of snapshot.querySelectorAll(':scope > article')) {
      const id = row.dataset.rowId;
      if (!id || tokens.has(id) || !row.querySelector('details') ||
          (shared && row.nextElementSibling?.dataset.contextFor !== id)) throw new Error('Invalid timeline row');
      tokens.set(id, row.querySelector(selectionInput)?.value);
    }

    const download = snapshot.querySelector(downloadButton);
    if (shared ? Boolean(refreshedReport) !== Boolean(download) : report && !download) {
      throw new Error('Invalid report controls');
    }
    const focused = document.activeElement;
    const restoreFocus = results.contains(focused);
    const checked = Array.from(results.querySelectorAll(`${selectionInput}:checked`));
    if (checked.some(input => tokens.get(input.closest('article').dataset.rowId) !== input.value)) {
      selectionInvalidated = true;
      for (const input of checked) input.checked = false;
      selectionStatus.textContent = 'Timeline results changed. Select entries again to download an incident report.';
    }
    if (selectionInvalidated && download) download.disabled = true;

    const children = Array.from(snapshot.children, child => {
      if (child.localName !== 'article') {
        const old = child.dataset.contextFor ? contexts.get(child.dataset.contextFor) : metadata.shift();
        return old?.isEqualNode(child) ? old : child;
      }
      const old = rows.get(child.dataset.rowId);
      if (!old) return child;
      const selection = child.querySelector(selectionInput);
      const oldSelection = old.querySelector(selectionInput);
      // Shared matches are immutable. Their adjacent panels are reconciled
      // separately, so a retained selection can stay mounted and focused.
      if (shared && selection?.value === oldSelection?.value) return old;
      child.querySelector('details').open = old.querySelector('details').open;
      if (selection && oldSelection) selection.checked = oldSelection.checked;
      const sameSelection = selection ? selection.isEqualNode(oldSelection) : !oldSelection;
      return old.isEqualNode(child) || (!shared && sameSelection && updateContext(old, child)) ? old : child;
    });

    if (shared && !report?.isEqualNode(refreshedReport)) {
      if (report && refreshedReport) report.replaceWith(refreshedReport);
      else if (report) report.remove();
      else if (refreshedReport) selectionStatus.before(refreshedReport);
      report = refreshedReport;
    }
    const retained = new Set(children);
    for (const child of previous) {
      if (!retained.has(child)) child.remove();
    }
    let current = results.firstElementChild;
    for (const child of children) {
      if (child === current) current = current.nextElementSibling;
      else results.insertBefore(child, current);
    }
    if (restoreFocus && focused.isConnected && document.activeElement !== focused) focused.focus({preventScroll: true});
  }

  async function refresh(signal) {
    if (signal.aborted) return;
    let delay = 1000;
    try {
      const headers = token ? {[tokenHeader]: token, [revisionHeader]: revision} : {};
      const response = await fetch(refreshPage ? url : watchURL, {signal, headers, cache: 'no-store', redirect: 'error'});
      if (signal.aborted) return;
      if (!refreshPage && response.status === 404 && !token) {
        refreshPage = true;
        delay = 0;
        return;
      }
      if (response.status === 410 && token) {
        token = '';
        revision = '0';
        delay = 0;
        return;
      }
      const incomingToken = response.headers.get(tokenHeader);
      const incomingRevision = response.headers.get(revisionHeader);
      const validToken = tokenPattern.test(incomingToken);
      if (!refreshPage && (response.status === 202 || response.status === 204)) {
        const expectedToken = token ? incomingToken === token : response.status === 202 && validToken;
        if (!expectedToken || incomingRevision !== revision) throw new Error('Invalid Watch progress');
        token = incomingToken;
        status.textContent = 'Watching';
        if (response.status === 202) delay = 25;
        return;
      }
      const type = response.headers.get('content-type')?.split(';', 1)[0].trim().toLowerCase();
      if (response.status !== 200 || type !== 'text/html') throw new Error('Invalid timeline response');
      if (!refreshPage && (!validToken || !/^(0|[1-9]\d*)$/.test(incomingRevision) ||
          (token && (incomingToken !== token || BigInt(incomingRevision) <= BigInt(revision))))) throw new Error('Invalid Watch session');
      const html = await response.text();
      if (signal.aborted) return;
      const page = new DOMParser().parseFromString(html, 'text/html');
      const snapshots = page.querySelectorAll('#timeline-results');
      if (snapshots.length !== 1 || (shared && !page.body.hasAttribute('data-shared-timeline'))) {
        throw new Error('Invalid timeline snapshot');
      }
      reconcile(snapshots[0], page.getElementById(reportID));
      if (!refreshPage) {
        token = incomingToken;
        revision = incomingRevision;
      }
      status.textContent = 'Watching';
    } catch {
      if (!signal.aborted) status.textContent = 'Watching · refresh failed; retrying';
    } finally {
      if (!signal.aborted) timer = setTimeout(() => refresh(signal), delay);
    }
  }

  button.addEventListener('click', () => {
    if (session) {
      stop();
    } else {
      session = new AbortController();
      button.textContent = 'Stop Watch';
      button.setAttribute('aria-pressed', 'true');
      status.textContent = 'Watching';
      refresh(session.signal);
    }
  });
  window.addEventListener('pagehide', event => {
    stop();
    if (!refreshPage && token && !event.persisted) {
      fetch(watchURL, {method: 'DELETE', headers: {[tokenHeader]: token}, keepalive: true}).catch(() => {});
    }
  });
})();
