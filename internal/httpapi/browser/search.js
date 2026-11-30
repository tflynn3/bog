(() => {
  const form = document.getElementById('search-form');
  const results = document.getElementById('results');
  const status = document.getElementById('search-status');
  const next = document.getElementById('next');
  let filters = null;
  let cursor = '';
  let sequence = 0;

  async function load(params, current) {
    next.disabled = true;
    status.textContent = 'Searching…';
    try {
      const response = await fetch(((document.body.dataset.projectPrefix || '') + '/query?') + params.toString());
      if (!response.ok) throw new Error((await response.text()).trim() || `HTTP ${response.status}`);
      const body = await response.text();
      const rows = body.split('\n').filter(line => line !== '').map(line => JSON.parse(line));
      if (current !== sequence) return;
      const fragment = document.createDocumentFragment();
      for (const row of rows) {
        if (typeof row.ts !== 'string' || typeof row.line !== 'string') throw new Error('Invalid query response');
        const tr = document.createElement('tr');
        for (const value of [row.ts, row.line]) {
          const td = document.createElement('td');
          td.textContent = value;
          tr.appendChild(td);
        }
        fragment.appendChild(tr);
      }
      results.replaceChildren(fragment);
      cursor = response.headers.get('Bog-Next-Cursor') || '';
      next.disabled = !cursor;
      status.textContent = rows.length ? '' : 'No results';
    } catch (error) {
      if (current !== sequence) return;
      results.replaceChildren();
      cursor = '';
      status.textContent = `Search failed: ${error.message}`;
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    filters = new URLSearchParams({start: form.elements.start.value, end: form.elements.end.value, contains: form.elements.contains.value});
    cursor = '';
    const params = new URLSearchParams(filters);
    params.set('page', '1');
    load(params, ++sequence);
  });
  next.addEventListener('click', () => {
    if (!cursor || !filters) return;
    const params = new URLSearchParams(filters);
    params.set('cursor', cursor);
    load(params, ++sequence);
  });
})();
