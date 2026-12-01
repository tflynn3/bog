package httpapi

import (
	"bytes"
	"html/template"
	"os"
	"strings"
	"testing"
)

func TestPatternsTemplate(t *testing.T) {
	type field struct{ ID, Label, Type, Value string }
	type pattern struct {
		ID, Label string
		Fields    []field
	}
	type row struct {
		TS, Line, Pattern string
		Fields            []field
	}
	view := struct {
		Prefix, Start, End, Limit, Pattern, Field, Op, Value, Status string
		Patterns                                                     []pattern
		Rows                                                         []row
	}{
		Prefix: "/projects/alpha", Start: "2026-01-01T00:00:00Z", End: "2026-01-01T00:01:00Z", Limit: "1000",
		Pattern: "p1", Field: "f1", Op: "gte", Value: "10", Status: "One result",
		Patterns: []pattern{{ID: "p1", Label: "dispatch", Fields: []field{{ID: "f1", Label: "attempt", Type: "integer"}}}},
		Rows:     []row{{TS: "2026-01-01T00:00:01Z", Pattern: "p1", Line: `dispatch attempt=10 <script>alert("x")</script> & done`, Fields: []field{{ID: "f1", Type: "integer", Value: "10"}}}},
	}
	data, err := os.ReadFile("browser/patterns.html")
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := template.New("patterns").Parse(string(data))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := tmpl.Execute(&out, view); err != nil {
		t.Fatal(err)
	}
	result := out.String()
	for _, want := range []string{
		`method="get" action="/projects/alpha/patterns"`, `href="/projects/alpha/"`,
		`<option value="p1" selected>`, `<option value="f1" selected>attempt (integer, inferred)</option>`,
		`<option value="gte" selected>`, `name="value" value="10"`,
		`<pre>dispatch attempt=10 &lt;script&gt;alert(&#34;x&#34;)&lt;/script&gt; &amp; done</pre>`,
	} {
		if !strings.Contains(result, want) {
			t.Errorf("rendered page missing %q", want)
		}
	}
	if strings.Count(result, `<article class="pattern-result">`) != 1 {
		t.Error("expected exactly one result")
	}
	view.Rows = nil
	out.Reset()
	if err := tmpl.Execute(&out, view); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `<option value="f1" selected>attempt (integer, inferred)</option>`) {
		t.Error("selected catalog field missing without rows")
	}
}
