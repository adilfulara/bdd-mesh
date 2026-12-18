package mesh

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/itchyny/gojq"
	"k8s.io/apimachinery/pkg/util/validation"
)

// suffixVar is the built-in variable that holds the scenario suffix.
const suffixVar = "suffix"

// varNamePattern matches a variable name that is valid both in os.Expand and in jq.
var varNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// namespacePrefix starts ${namespace:<name>}, which gives the real name of a logical namespace.
const namespacePrefix = "namespace:"

// namespaceRef matches ${namespace:<name>}, the one form that also expands in a jq expression.
var namespaceRef = regexp.MustCompile(`\$\{namespace:([^}]*)\}`)

// reservedVars cannot be set in Options.Vars: suffix is built in, namespace keeps one meaning
// next to ${namespace:<name>}, a bound $ENV would hide jq's environment, and jq never looks up
// $__loc__.
var reservedVars = []string{suffixVar, "namespace", "ENV", "__loc__"}

// ValidateVars reports every bad or reserved variable name at once.
func ValidateVars(vars map[string]string) error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(vars)) {
		switch {
		case slices.Contains(reservedVars, name):
			errs = append(errs, fmt.Errorf("variable %q is reserved", name))
		case !varNamePattern.MatchString(name):
			errs = append(errs, fmt.Errorf(
				"variable %q: use letters, digits and underscores, not starting with a digit",
				name,
			))
		}
	}
	return errors.Join(errs...)
}

// expandVars replaces $name and ${name} in text with os.Expand, and ${namespace:<name>} with
// the real namespace name. $$ is a literal $. An unknown name, a shell special such as $1, ${}
// or an unclosed ${ is an error, so a typo never expands to an empty string.
func expandVars(text string, vars map[string]string) (string, error) {
	if err := checkBraces(text); err != nil {
		return "", err
	}
	var unknown []string
	var nsErr error
	out := os.Expand(text, func(name string) string {
		if name == "$" {
			return "$"
		}
		if logical, ok := strings.CutPrefix(name, namespacePrefix); ok {
			realName, err := realNamespace(logical, vars[suffixVar])
			if err != nil && nsErr == nil {
				nsErr = err
			}
			return realName
		}
		v, ok := vars[name]
		if !ok && !slices.Contains(unknown, name) {
			unknown = append(unknown, name)
		}
		return v
	})
	if nsErr != nil {
		return "", nsErr
	}
	if len(unknown) > 0 {
		return "", fmt.Errorf(
			"unknown variable %s: known are %s; write $$ for a literal $",
			quoteJoin(unknown), quoteJoin(slices.Sorted(maps.Keys(vars))),
		)
	}
	return out, nil
}

// expandNamespaces replaces only ${namespace:<name>} in a jq expression. jq has its own $, and
// ${ is never valid jq, so the form cannot clash with it.
func expandNamespaces(expr, suffix string) (string, error) {
	var nsErr error
	out := namespaceRef.ReplaceAllStringFunc(expr, func(m string) string {
		realName, err := realNamespace(namespaceRef.FindStringSubmatch(m)[1], suffix)
		if err != nil && nsErr == nil {
			nsErr = err
		}
		return realName
	})
	if nsErr != nil {
		return "", nsErr
	}
	return out, nil
}

// realNamespace returns the real name of a logical namespace: "ns-server" becomes
// "ns-server-<suffix>". The real name must be a DNS-1123 label.
func realNamespace(logical, suffix string) (string, error) {
	if logical == "" {
		return "", errors.New(
			"${namespace:} needs a namespace name, for example ${namespace:ns-server}",
		)
	}
	realName := logical + "-" + suffix
	if errs := validation.IsDNS1123Label(realName); len(errs) > 0 {
		return "", fmt.Errorf("${namespace:%s}: %q is not a valid namespace name: %s",
			logical, realName, strings.Join(errs, "; "))
	}
	return realName, nil
}

// checkBraces finds the ${ forms that os.Expand drops without a word: ${} and ${ with no }.
func checkBraces(text string) error {
	for i := 0; i < len(text)-1; i++ {
		if text[i] != '$' {
			continue
		}
		switch text[i+1] {
		case '$':
			i++
		case '{':
			end := strings.IndexByte(text[i+2:], '}')
			if end < 0 {
				return fmt.Errorf("unclosed ${ in %q", text)
			}
			if end == 0 {
				return fmt.Errorf("empty ${} in %q", text)
			}
		}
	}
	return nil
}

// compileJQ compiles expr with every variable in vars bound as $name, in sorted order. It
// returns the values in the same order for gojq.Code.Run.
func compileJQ(expr string, vars map[string]string) (*gojq.Code, []any, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil, errors.New("mesh: jq expression is empty")
	}
	q, err := gojq.Parse(expr)
	if err != nil {
		return nil, nil, fmt.Errorf("mesh: parse jq %q: %w", expr, err)
	}
	names := slices.Sorted(maps.Keys(vars))
	jqNames := make([]string, len(names))
	values := make([]any, len(names))
	for i, name := range names {
		jqNames[i] = "$" + name
		values[i] = vars[name]
	}
	code, err := gojq.Compile(q, gojq.WithVariables(jqNames))
	if err != nil {
		return nil, nil, fmt.Errorf("mesh: compile jq %q: %w", expr, err)
	}
	return code, values, nil
}

// jqVarRef matches a $name reference in a jq expression.
var jqVarRef = regexp.MustCompile(`\$([A-Za-z_][A-Za-z0-9_]*)`)

// usedVars returns the sorted names in vars that expr references as $name. The kubectl hint
// passes only these, so it stays short.
func usedVars(expr string, vars map[string]string) []string {
	var used []string
	for _, m := range jqVarRef.FindAllStringSubmatch(expr, -1) {
		if _, ok := vars[m[1]]; ok && !slices.Contains(used, m[1]) {
			used = append(used, m[1])
		}
	}
	slices.Sort(used)
	return used
}

func quoteJoin(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = fmt.Sprintf("%q", n)
	}
	return strings.Join(quoted, ", ")
}
