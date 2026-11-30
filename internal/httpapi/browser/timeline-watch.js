(() => {
  const results = document.getElementById('timeline-results');
  const params = new URLSearchParams(location.search);
  if (!results || !params.get('start') || !params.get('key') || !params.get('value')) return;

  const url = location.pathname + location.search;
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

  function reconcile(snapshot) {
    const previous = Array.from(results.children);
    const rows = new Map();
    const metadata = [];
    for (const child of previous) {
      if (child.localName === 'article') rows.set(child.dataset.rowId, child);
      else metadata.push(child);
    }

    // Validate the incoming order before touching the live results.
    const seen = new Set();
    const children = Array.from(snapshot.children, child => {
      if (child.localName !== 'article') {
        const old = metadata.shift();
        return old?.isEqualNode(child) ? old : child;
      }
      const id = child.dataset.rowId;
      const details = child.querySelector('details');
      if (!id || seen.has(id) || !details) throw new Error('Invalid timeline row');
      seen.add(id);

      const old = rows.get(id);
      if (!old) return child;
      details.open = old.querySelector('details')?.open ?? false;
      return old.isEqualNode(child) ? old : child;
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
    try {
      const response = await fetch(url, {signal, cache: 'no-store', redirect: 'error'});
      if (signal.aborted) return;
      const type = response.headers.get('content-type')?.split(';', 1)[0].trim().toLowerCase();
      if (response.status !== 200 || type !== 'text/html') throw new Error('Invalid timeline response');
      const html = await response.text();
      if (signal.aborted) return;
      const snapshots = new DOMParser().parseFromString(html, 'text/html').querySelectorAll('#timeline-results');
      if (snapshots.length !== 1) throw new Error('Invalid timeline snapshot');
      reconcile(snapshots[0]);
      if (status.textContent !== 'Watching') status.textContent = 'Watching';
    } catch {
      if (!signal.aborted) status.textContent = 'Watching · refresh failed; retrying';
    } finally {
      if (!signal.aborted) timer = setTimeout(() => refresh(signal), 1000);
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
  window.addEventListener('pagehide', stop);
})();
