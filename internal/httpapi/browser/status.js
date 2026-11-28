(() => {
  const unavailable = 'Unavailable';
  const set = (id, value) => { document.getElementById(id).textContent = value; };
  const byteCount = value => Number.isInteger(value) && value >= 0;

  async function load(path) {
    try {
      const response = await fetch(path, { cache: 'no-store', signal: AbortSignal.timeout(5000) });
      return response.ok ? await response.json() : null;
    } catch {
      return null;
    }
  }

  async function showDatabaseStatus() {
    const status = await load('/statusz');
    set('database-health', status?.health === 'online' ? 'Online' : unavailable);

    const write = document.getElementById('write-status');
    if (status?.write_status === 'disk_full' || status?.filesystem_available_bytes === 0) {
      write.textContent = 'Disk full. Free space to resume writes.';
      write.dataset.warning = '';
    } else if (status?.write_status === 'ready') {
      write.textContent = 'Ready';
    } else {
      write.textContent = status?.write_status === 'not_ready' ? 'Not ready' : unavailable;
    }

    for (const [id, field] of [
      ['resident-memory-bytes', 'resident_memory_bytes'],
      ['resident-memory-budget-bytes', 'resident_memory_budget_bytes'],
      ['data-directory-allocated-bytes', 'data_directory_allocated_bytes'],
      ['filesystem-available-bytes', 'filesystem_available_bytes'],
    ]) {
      const value = status?.[field];
      set(id, byteCount(value) ? String(value) : unavailable);
    }
  }

  async function showCheckpointCompression() {
    const checkpoint = await load('/checkpointz');
    const uncompressed = checkpoint?.uncompressed_bytes;
    const stored = checkpoint?.stored_bytes;
    let ratio = unavailable;
    if (uncompressed === 0 && stored === 0) {
      ratio = 'No checkpoint yet';
    } else if (byteCount(uncompressed) && uncompressed > 0 && byteCount(stored) && stored > 0) {
      ratio = (uncompressed / stored).toFixed(2);
    }
    set('checkpoint-compression-ratio', ratio);
  }

  showDatabaseStatus();
  showCheckpointCompression();
})();
