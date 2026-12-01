package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"bog/internal/store"
)

func TestBrowserPatternFieldSelection(t *testing.T) {
	chromium := browserChromium(t)
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	const dispatchRaw = "\n  dispatch attempt=+010 <img src=x>\x00\r\n"
	const storageRaw = "storage job=ready queue=fast"
	source := newPatternFixture(t, []store.Row{
		{TS: start, Line: "dispatch attempt=2 <img src=x>\x00"},
		{TS: start, Line: dispatchRaw},
		{TS: start, Line: "storage job=pending queue=slow"},
		{TS: start, Line: storageRaw},
	})
	catalog := source.PatternModel().Catalog()
	if len(catalog) != 2 || len(catalog[0].Fields) != 1 || len(catalog[1].Fields) != 2 ||
		catalog[0].Fields[0].ID != catalog[1].Fields[0].ID {
		t.Fatalf("expected two patterns that share a field ID, got %+v", catalog)
	}
	bounds := url.Values{
		"start":   {start.Format(time.RFC3339Nano)},
		"end":     {start.Add(time.Second).Format(time.RFC3339Nano)},
		"pattern": {catalog[0].ID}, "field": {catalog[0].Fields[0].ID}, "op": {"gte"}, "value": {"10"},
	}
	fixture, err := json.Marshal([]string{patternsPath + "?" + bounds.Encode(), dispatchRaw, storageRaw})
	if err != nil {
		t.Fatal(err)
	}

	a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	mux := http.NewServeMux()
	mux.Handle(patternsPath, a)
	mux.Handle("/", NewBrowserHandler(nil))
	mux.HandleFunc("GET /test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, err := fmt.Fprintf(w, `<!doctype html><script>const fixture = %s;</script><script defer src="/test/driver.js"></script>
<body><iframe hidden src="/test/wait"></iframe></body>`, fixture)
		if err != nil {
			t.Errorf("serve test page: %v", err)
		}
	})
	mux.HandleFunc("GET /test/driver.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		if _, err := io.WriteString(w, patternFieldDriver); err != nil {
			t.Errorf("serve test driver: %v", err)
		}
	})
	mux.HandleFunc("GET /test/wait", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-done:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	})
	mux.HandleFunc("POST /test/done", func(w http.ResponseWriter, r *http.Request) {
		close(done)
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	runBrowserScenario(t, ctx, chromium, server.URL+"/test")
}

const patternFieldDriver = `
const [initialURL, dispatchRaw, storageRaw] = fixture;
const frame = document.createElement('iframe');
const load = action => new Promise(resolve => {
  frame.addEventListener('load', resolve, {once: true});
  action();
});
const assert = (ok, message) => { if (!ok) throw Error(message); };
const select = (input, value) => {
  input.value = value;
  input.dispatchEvent(new Event('change'));
};
const results = () => Array.from(frame.contentDocument.querySelectorAll('.pattern-result pre'));
const form = () => frame.contentDocument.getElementById('pattern-search-form');

async function run() {
  frame.src = initialURL;
  await load(() => document.body.append(frame));
  const {pattern, field, op, value} = form().elements;
  const dispatch = pattern.value;
  const storage = Array.from(pattern.options).find(option => option.textContent.startsWith('storage')).value;
  const fieldID = field.value;
  const gte = op.querySelector('[value="gte"]');
  const labels = () => Array.from(field.options, option => option.textContent).join('|');
  assert(fieldID && op.value === 'gte' && !gte.disabled && value.value === '10', 'direct URL lost the selected integer filter');
  assert(labels() === 'Any field|attempt (integer, inferred)', 'dispatch exposed another pattern’s fields');
  const raw = results();
  assert(raw.length === 1 && raw[0].textContent === dispatchRaw && raw[0].children.length === 0,
         'dispatch raw line changed in the DOM');

  select(pattern, storage);
  assert(field.value === '' && value.value === '' && value.disabled && op.value === 'eq' && op.disabled,
         'pattern change retained a stale field, value, or operator');
  assert(labels() === 'Any field|job (string, inferred)|queue (string, inferred)', 'storage exposed another pattern’s fields');
  select(field, fieldID);
  assert(gte.disabled && !op.disabled && !value.disabled && op.value === 'eq', 'string field allowed gte');
  select(pattern, dispatch);
  assert(field.value === '' && value.value === '' && gte.disabled, 'reselecting a pattern restored a stale filter');
  select(field, fieldID);
  assert(!gte.disabled, 'integer field did not enable gte');
  select(pattern, '');
  assert(field.disabled && field.options.length === 1 && op.disabled && value.disabled, 'all patterns allowed a field filter');

  select(pattern, storage);
  select(field, fieldID);
  value.value = 'ready';
  await load(() => form().querySelector('button').click());
  const submitted = new URL(frame.contentWindow.location.href).searchParams;
  assert(submitted.get('pattern') === storage && submitted.get('field') === fieldID &&
         submitted.get('op') === 'eq' && submitted.get('value') === 'ready', 'GET submitted the wrong field filter');
  const storageResults = results();
  assert(storageResults.length === 1 && storageResults[0].textContent === storageRaw, 'GET did not return the exact storage line');
}

run().then(() => {
  document.documentElement.dataset.browserTest = 'passed';
}, error => {
  document.documentElement.dataset.browserTest = error.message;
}).finally(() => fetch('/test/done', {method: 'POST'}));
`
