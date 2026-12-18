package steps

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// jqColumn holds jq expressions. It does not expand, because jq has its own $: every variable
// is a jq variable there instead.
const jqColumn = "jq"

// tableRows reads a table whose first row is the header. Each body row becomes a map from
// column name to cell value. Every cell except the jq column expands the scenario variables, so
// a bad variable fails the whole table before any work starts. Every name in required must be
// a column.
func tableRows(
	msc *mesh.Scenario,
	tbl *godog.Table,
	required ...string,
) ([]map[string]string, error) {
	if msc == nil {
		return nil, errors.New("scenario is nil")
	}
	if tbl == nil || len(tbl.Rows) < 2 {
		return nil, fmt.Errorf("the table needs a header row and at least one row")
	}
	header := make([]string, len(tbl.Rows[0].Cells))
	for i, c := range tbl.Rows[0].Cells {
		header[i] = strings.TrimSpace(c.Value)
		if header[i] == "" {
			return nil, fmt.Errorf("column %d has no name", i+1)
		}
		if slices.Contains(header[:i], header[i]) {
			return nil, fmt.Errorf("the table has two %q columns", header[i])
		}
	}
	for _, name := range required {
		if !slices.Contains(header, name) {
			return nil, fmt.Errorf("the table has no %q column", name)
		}
	}
	rows := make([]map[string]string, 0, len(tbl.Rows)-1)
	for n, r := range tbl.Rows[1:] {
		row := make(map[string]string, len(header))
		for i, c := range r.Cells {
			value := strings.TrimSpace(c.Value)
			if header[i] != jqColumn {
				expanded, err := msc.Expand(value)
				if err != nil {
					return nil, fmt.Errorf("row %d, column %q: %w", n+1, header[i], err)
				}
				value = expanded
			}
			row[header[i]] = value
		}
		rows = append(rows, row)
	}
	return rows, nil
}
