package metricsx

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// Descriptor is the name and label names of one metric family, as a collector describes it.
type Descriptor struct {
	Name   string
	Labels []string // sorted: variable labels and the names of constant labels
}

var (
	descPattern = regexp.MustCompile(`^Desc\{fqName: "([^"]*)", help: "(?:[^"\\]|\\.)*", (?:unit: "(?:[^"\\]|\\.)*", )?constLabels: \{(.*)\}, variableLabels: \{([^}]*)\}\}$`)
	constLabel  = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="(?:[^"\\]|\\.)*"`)
)

// Describe returns what c announces about its metrics. It parses Desc.String(), the only way to read a
// Desc, and panics on a string it does not understand.
func Describe(c prometheus.Collector) []Descriptor {
	descs := make(chan *prometheus.Desc)
	go func() {
		defer close(descs)
		c.Describe(descs)
	}()
	var out []Descriptor
	for d := range descs {
		out = append(out, parseDesc(d.String()))
	}
	return out
}

func parseDesc(s string) Descriptor {
	m := descPattern.FindStringSubmatch(s)
	if m == nil {
		panic(fmt.Sprintf("metricsx: cannot parse %s", s))
	}
	d := Descriptor{Name: m[1]}
	for _, c := range constLabel.FindAllStringSubmatch(m[2], -1) {
		d.Labels = append(d.Labels, c[1])
	}
	if m[3] != "" {
		d.Labels = append(d.Labels, strings.Split(m[3], ",")...)
	}
	slices.Sort(d.Labels)
	return d
}

// Recording is a prometheus.Registerer that remembers the collectors registered through it.
type Recording struct {
	prometheus.Registerer
	Collectors []prometheus.Collector
}

// Register records c and registers it.
func (r *Recording) Register(c prometheus.Collector) error {
	r.Collectors = append(r.Collectors, c)
	return r.Registerer.Register(c)
}

// MustRegister records the collectors and registers them.
func (r *Recording) MustRegister(cs ...prometheus.Collector) {
	r.Collectors = append(r.Collectors, cs...)
	r.Registerer.MustRegister(cs...)
}
