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
  status.style.marginLeft = '0.75em';
  controls.append(button, status);
  results.before(controls);

  let watching = false;
  let generation = 0;
  let timer = null;
  let controller = null;

  function stop() {
    watching = false;
    generation++;
    clearTimeout(timer);
    timer = null;
    if (controller) controller.abort();
    controller = null;
    button.textContent = 'Resume Watch';
    button.setAttribute('aria-pressed', 'false');
    status.textContent = 'Stopped';
  }

  async function refresh(current) {
    const request = new AbortController();
    controller = request;
    try {
      const response = await fetch(url, {signal: request.signal, cache: 'no-store'});
      if (!response.ok || response.redirected || !response.headers.get('content-type')?.toLowerCase().startsWith('text/html')) throw new Error('Invalid timeline response');
      const html = await response.text();
      const doc = new DOMParser().parseFromString(html, 'text/html');
      const snapshots = doc.querySelectorAll('#timeline-results');
      if (snapshots.length !== 1) throw new Error('Invalid timeline snapshot');
      if (!watching || current !== generation) return;
      const open = new Set(Array.from(results.querySelectorAll('article[data-row-id]')).filter(row => row.querySelector('details')?.open).map(row => row.getAttribute('data-row-id')));
      const snapshot = snapshots[0];
      for (const row of snapshot.querySelectorAll('article[data-row-id]')) {
        if (open.has(row.getAttribute('data-row-id'))) {
          const details = row.querySelector('details');
          if (details) details.open = true;
        }
      }
      results.replaceChildren(...snapshot.childNodes);
      status.textContent = 'Watching';
    } catch (error) {
      if (watching && current === generation) status.textContent = 'Watching · refresh failed; retrying';
    } finally {
      if (controller === request) controller = null;
      if (watching && current === generation) timer = setTimeout(() => refresh(current), 1000);
    }
  }

  button.addEventListener('click', () => {
    if (watching) {
      stop();
    } else {
      watching = true;
      const current = ++generation;
      button.textContent = 'Stop Watch';
      button.setAttribute('aria-pressed', 'true');
      status.textContent = 'Watching';
      refresh(current);
    }
  });
  window.addEventListener('pagehide', stop);
})();
