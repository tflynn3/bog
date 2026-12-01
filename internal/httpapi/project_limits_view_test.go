package httpapi

import (
	"bytes"
	"html/template"
	"strings"
	"testing"
)

func TestProjectLimitsTemplate(t *testing.T) {
	tmpl, err := template.ParseFS(browserAssets, "browser/project-limits.html")
	if err != nil {
		t.Fatal(err)
	}
	type usage struct {
		Limit    *int
		InFlight int
		AtLimit  bool
		Refused  uint64
	}
	type limits struct{ Writes, Searches usage }
	one := 1
	for _, tc := range []struct {
		name   string
		writes usage
		want   string
	}{
		{"saturated", usage{Limit: &one, InFlight: 1, AtLimit: true, Refused: 1}, "1 / 1, At limit, 1 refused"},
		{"recovered", usage{Limit: &one, Refused: 1}, "0 / 1, 1 refused"},
		{"uncapped", usage{InFlight: 2, Refused: 3}, "2 / uncapped, 3 refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := map[string]limits{
				"b":   {Writes: usage{Limit: &one}, Searches: usage{Limit: &one}},
				"a<&": {Writes: tc.writes, Searches: usage{InFlight: 4}},
			}
			var out bytes.Buffer
			if err := tmpl.ExecuteTemplate(&out, "projectLimits", data); err != nil {
				t.Fatal(err)
			}
			got := out.String()
			for _, want := range []string{"Project limits", "scope=\"col\"", "scope=\"row\"", "a&lt;&amp;", tc.want, "0 / 1, 0 refused", "4 / uncapped, 0 refused"} {
				if !strings.Contains(got, want) {
					t.Errorf("missing %q in %s", want, got)
				}
			}
			if strings.Index(got, "a&lt;&amp;") > strings.Index(got, ">b</th>") {
				t.Error("projects are not sorted")
			}
		})
	}
}
