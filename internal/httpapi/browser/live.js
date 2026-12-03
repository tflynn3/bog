(() => {
  const section = document.getElementById('live-tail');
  const button = document.getElementById('live-toggle');
  const status = document.getElementById('live-status');
  const rows = document.getElementById('live-results');
  const prefix = document.body.dataset.projectPrefix || '';
  const searches = prefix ? document.querySelectorAll('[data-search-panel]') : [];

  let source = null;

  function disconnect(connection) {
    if (source !== connection) return;
    connection.close();
    source = null;
    status.textContent = 'Disconnected';
    button.textContent = 'Live tail';
    if (searches.length) section.before(...searches);
  }

  button.addEventListener('click', () => {
    if (source) {
      disconnect(source);
      return;
    }
    rows.replaceChildren();
    status.textContent = 'Connecting…';
    button.textContent = 'Stop live tail';
    const connection = new EventSource(prefix + '/tail');
    source = connection;
    // Keep the current searches for Stop while the project shows live rows.
    for (const search of searches) search.remove();
    connection.addEventListener(prefix ? 'ready' : 'open', () => {
      if (source === connection) status.textContent = 'Live';
    });
    connection.onmessage = event => {
      if (source !== connection) return;
      try {
        const row = JSON.parse(event.data);
        if (typeof row.ts !== 'string' || typeof row.line !== 'string') throw new Error('Invalid live row');
        const tr = rows.insertRow();
        tr.insertCell().textContent = row.ts;
        tr.insertCell().textContent = row.line;
      } catch {
        disconnect(connection);
      }
    };
    connection.onerror = () => disconnect(connection);
  });
})();
