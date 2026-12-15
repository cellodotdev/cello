package app

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/metricsx"
)

// registeredMetrics returns the descriptors of every metric newMetrics registers, by name.
func registeredMetrics(t *testing.T) map[string]metricsx.Descriptor {
	t.Helper()
	// sql.Open does not connect; the pool collector only reads db.Stats().
	db, err := sql.Open("pgx", "postgres://unused")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	reg := &metricsx.Recording{Registerer: prometheus.NewRegistry()}
	newMetrics(reg, db)

	out := map[string]metricsx.Descriptor{}
	for _, c := range reg.Collectors {
		for _, d := range metricsx.Describe(c) {
			out[d.Name] = d
		}
	}
	return out
}

var metricToken = regexp.MustCompile(`cello_[a-z0-9_]+`)

// dashboardExpressions returns every PromQL expression and variable query of the dashboard JSON.
func dashboardExpressions(t *testing.T, raw []byte) (uid string, panels int, exprs []string) {
	t.Helper()
	var d struct {
		UID    string `json:"uid"`
		Panels []struct {
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
		Templating struct {
			List []struct {
				Query json.RawMessage `json:"query"`
			} `json:"list"`
		} `json:"templating"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	for _, p := range d.Panels {
		for _, target := range p.Targets {
			exprs = append(exprs, target.Expr)
		}
	}
	for _, v := range d.Templating.List {
		var query string
		var object struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal(v.Query, &query); err != nil {
			if err := json.Unmarshal(v.Query, &object); err != nil {
				t.Fatalf("variable query %s: %v", v.Query, err)
			}
			query = object.Query
		}
		exprs = append(exprs, query)
	}
	return d.UID, len(d.Panels), exprs
}

func TestDashboardsUseExportedMetrics(t *testing.T) {
	registered := registeredMetrics(t)
	known := func(token string) bool {
		if _, ok := registered[token]; ok {
			return true
		}
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			if name, ok := strings.CutSuffix(token, suffix); ok {
				if _, ok := registered[name]; ok {
					return true
				}
			}
		}
		return false
	}

	files, err := filepath.Glob("../../charts/cello/files/dashboards/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards found (err %v)", err)
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			uid, panels, exprs := dashboardExpressions(t, raw)
			if uid == "" || panels < 1 {
				t.Errorf("uid %q, %d panels: a dashboard needs a uid and at least one panel", uid, panels)
			}
			for _, expr := range exprs {
				for _, token := range metricToken.FindAllString(expr, -1) {
					if !known(token) {
						t.Errorf("%q uses %s, which the orchestrator does not export", expr, token)
					}
				}
			}
		})
	}
}

// referenceRow matches a metric row of docs/observability.md: the name and the label cell.
var referenceRow = regexp.MustCompile("^\\| `(cello_[a-z0-9_]+)` \\|[^|]*\\|([^|]*)\\|")

var backticked = regexp.MustCompile("`([a-z_]+)`")

func TestMetricsReferenceMatchesCode(t *testing.T) {
	raw, err := os.ReadFile("../../docs/observability.md")
	if err != nil {
		t.Fatal(err)
	}
	documented := map[string][]string{}
	for _, line := range strings.Split(string(raw), "\n") {
		m := referenceRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		var labels []string
		for _, l := range backticked.FindAllStringSubmatch(m[2], -1) {
			labels = append(labels, l[1])
		}
		slices.Sort(labels)
		documented[m[1]] = labels
	}

	registered := registeredMetrics(t)
	var problems []string
	for name, d := range registered {
		labels, ok := documented[name]
		switch {
		case !ok:
			problems = append(problems, name+": missing from docs/observability.md")
		case !slices.Equal(d.Labels, labels):
			problems = append(problems, fmt.Sprintf("%s: labels in code %v, in reference %v", name, d.Labels, labels))
		}
	}
	for name := range documented {
		if _, ok := registered[name]; !ok {
			problems = append(problems, name+": documented but not registered")
		}
	}
	slices.Sort(problems)
	if len(problems) > 0 {
		t.Errorf("docs/observability.md and the code disagree:\n%s", strings.Join(problems, "\n"))
	}
}
