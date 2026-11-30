(() => {
  const section = document.getElementById('live-tail');
  const button = document.createElement('button');
  button.type = 'button';
  button.textContent = 'Live tail';

  const status = document.createElement('p');
  status.setAttribute('role', 'status');
  status.setAttribute('aria-live', 'polite');

  const table = document.createElement('table');
  table.setAttribute('aria-label', 'Live tail');
  const heading = table.createTHead().insertRow();
  for (const label of ['Timestamp', 'Raw line']) {
    const cell = document.createElement('th');
    cell.scope = 'col';
    cell.textContent = label;
    heading.appendChild(cell);
  }
  const rows = table.createTBody();
  section.append(button, status, table);

  let source = null;

  function disconnect(connection) {
    if (source !== connection) return;
    connection.close();
    source = null;
    status.textContent = 'Disconnected';
    button.textContent = 'Live tail';
  }

  button.addEventListener('click', () => {
    if (source) {
      disconnect(source);
      return;
    }
    rows.replaceChildren();
    status.textContent = 'Connecting…';
    button.textContent = 'Stop live tail';
    const connection = new EventSource((document.body.dataset.projectPrefix || '') + '/tail');
    source = connection;
    connection.addEventListener('ready', () => {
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
