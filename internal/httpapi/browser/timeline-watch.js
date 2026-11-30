(() => {
  const results = document.getElementById('timeline-results');
  const params = new URLSearchParams(location.search);
  if (!results || !params.get('start') || !params.get('key') || !params.get('value')) return;

  // Bind the report to the displayed search even while the search inputs are edited.
  document.getElementById('timeline-report-form')?.addEventListener('formdata', event => {
    for (const name of ['start', 'end', 'key', 'value']) {
      event.formData.set(name, params.get(name) ?? '');
    }
  });

  const url = location.pathname + location.search;
  const watchURL = '/timeline/watch' + location.search;
  const tokenHeader = 'Bog-Timeline-Watch';
  const revisionHeader = 'Bog-Timeline-Revision';
  const navigation = performance.getEntriesByType('navigation')[0];
  let token = navigation?.serverTiming?.find(entry => entry.name === 'bog-timeline-watch')?.description ?? '';
  let revision = '0';
  let legacy = false;

  // A following timeline uses one result article per match. Its raw preview
  // and context are ordinary content of that result, with no nested table rows.
  const following = !params.get('end');
  if (following) {
    const style = document.createElement('style');
    style.textContent = [
      '.timeline-raw-block { display: grid; grid-template-columns: 4.5rem minmax(0, 1fr); align-items: start; gap: .25rem; padding: .35rem .25rem; }',
      '.timeline-raw-label { font-weight: 600; }',
    ].join('\n');
    document.head.append(style);
    formatRawPreview(results);
  }

  const controls = document.createElement('div');
  const button = document.createElement('button');
  const status = document.createElement('span');
  button.type = 'button';
  button.textContent = 'Watch';
  button.setAttribute('aria-pressed', 'false');
  status.setAttribute('role', 'status');
  controls.style.marginBottom = '0.75rem';
  status.style.marginLeft = '0.75em';
  controls.append(button, status);
  results.before(controls);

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
    for (const table of snapshot.querySelectorAll('article > table.timeline-raw')) {
      const preview = table.ownerDocument.createElement('div');
      preview.className = 'timeline-raw';
      preview.setAttribute('role', 'group');
      preview.setAttribute('aria-label', 'Raw lines');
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

  function reconcile(snapshot) {
    if (following) formatRawPreview(snapshot);
    const previous = Array.from(results.children);
    const rows = new Map();
    const metadata = [];
    for (const child of previous) {
      if (child.localName === 'article') rows.set(child.dataset.rowId, child);
      else metadata.push(child);
    }

    const seen = new Set();
    for (const row of snapshot.querySelectorAll(':scope > article')) {
      const id = row.dataset.rowId;
      if (!id || seen.has(id) || !row.querySelector('details')) throw new Error('Invalid timeline row');
      seen.add(id);
    }
    const children = Array.from(snapshot.children, child => {
      if (child.localName !== 'article') {
        const old = metadata.shift();
        return old?.isEqualNode(child) ? old : child;
      }
      const old = rows.get(child.dataset.rowId);
      if (!old) return child;
      child.querySelector('details').open = old.querySelector('details').open;
      const selection = child.querySelector('input[name="row"]');
      const oldSelection = old.querySelector('input[name="row"]');
      if (selection && oldSelection) selection.checked = oldSelection.checked;
      return old.isEqualNode(child) || updateContext(old, child) ? old : child;
    });

    const retained = new Set(children);
    for (const child of previous) {
      if (!retained.has(child)) child.remove();
    }
    let current = results.firstElementChild;
    for (const child of children) {
      if (child === current) current = current.nextElementSibling;
      else results.insertBefore(child, current);
    }
  }

  async function refresh(signal) {
    if (signal.aborted) return;
    let delay = 1000;
    try {
      const headers = token ? {[tokenHeader]: token, [revisionHeader]: revision} : {};
      const response = await fetch(legacy ? url : watchURL, {signal, headers, cache: 'no-store', redirect: 'error'});
      if (signal.aborted) return;
      if (!legacy && response.status === 404 && !token) {
        legacy = true;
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
      const validToken = /^[0-9a-f]{32}$/.test(incomingToken);
      if (!legacy && (response.status === 202 || response.status === 204)) {
        const expectedToken = token ? incomingToken === token : response.status === 202 && validToken;
        if (!expectedToken || incomingRevision !== revision) throw new Error('Invalid Watch progress');
        token = incomingToken;
        status.textContent = 'Watching';
        if (response.status === 202) delay = 25;
        return;
      }
      const type = response.headers.get('content-type')?.split(';', 1)[0].trim().toLowerCase();
      if (response.status !== 200 || type !== 'text/html') throw new Error('Invalid timeline response');
      if (!legacy && (!validToken || !/^(0|[1-9]\d*)$/.test(incomingRevision) ||
          (token && (incomingToken !== token || BigInt(incomingRevision) <= BigInt(revision))))) throw new Error('Invalid Watch session');
      const html = await response.text();
      if (signal.aborted) return;
      const snapshots = new DOMParser().parseFromString(html, 'text/html').querySelectorAll('#timeline-results');
      if (snapshots.length !== 1) throw new Error('Invalid timeline snapshot');
      reconcile(snapshots[0]);
      if (!legacy) {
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
    if (token && !event.persisted) {
      fetch(watchURL, {method: 'DELETE', headers: {[tokenHeader]: token}, keepalive: true}).catch(() => {});
    }
  });
})();
