package mesh

import (
	"strings"
	"testing"
)

func TestExpandVars(t *testing.T) {
	vars := map[string]string{"rev": "stable", "suffix": "a1b2c3d4"}
	for _, tc := range []struct {
		in, want, err string
	}{
		{in: "$rev", want: "stable"},
		{in: "allow-${rev}-to-echo", want: "allow-stable-to-echo"},
		{in: "ns-$suffix", want: "ns-a1b2c3d4"},
		{in: "cost $$5", want: "cost $5"},
		{in: "$${rev}", want: "${rev}"},
		{in: "^foo$", want: "^foo$"},
		{in: "plain", want: "plain"},
		{in: "$nope", err: `unknown variable "nope"`},
		{in: "$1", err: `unknown variable "1"`},
		{in: "${}", err: "empty ${}"},
		{in: "${rev", err: "unclosed ${"},
		{in: "p: ${namespace:ns-client}/x", want: "p: ns-client-a1b2c3d4/x"},
		{in: "${namespace:}", err: "needs a namespace name"},
		{in: "${namespace:Bad_NS}", err: "not a valid namespace name"},
	} {
		got, err := expandVars(tc.in, vars)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("expandVars(%q) err = %v, want %q", tc.in, err, tc.err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("expandVars(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
}

func TestValidateVars(t *testing.T) {
	err := ValidateVars(
		map[string]string{
			"ok_1": "x", "suffix": "x", "namespace": "x", "ENV": "x", "1bad": "x", "a-b": "x",
		},
	)
	if err == nil {
		t.Fatal("want an error")
	}
	for _, name := range []string{
		`"suffix" is reserved`, `"namespace" is reserved`, `"ENV" is reserved`, `"1bad"`, `"a-b"`,
	} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error %q does not mention %s", err, name)
		}
	}
	if strings.Contains(err.Error(), "ok_1") {
		t.Errorf("error %q mentions a good name", err)
	}
}

func TestCompileJQBindsVars(t *testing.T) {
	vars := map[string]string{"td": "global", "suffix": "a1b2c3d4"}
	code, vals, err := compileJQ(`. == $td + "/ns/bar-" + $suffix`, vars)
	if err != nil {
		t.Fatal(err)
	}
	v, _ := code.Run("global/ns/bar-a1b2c3d4", vals...).Next()
	if v != true {
		t.Errorf("got %v, want true", v)
	}
	if _, _, err := compileJQ(`$nope`, vars); err == nil {
		t.Error("an unknown jq variable must fail to compile")
	}
}

func TestUsedVars(t *testing.T) {
	vars := map[string]string{"suffix": "x", "suffix2": "y", "td": "z"}
	got := usedVars(`$suffix2 == "\($td)"`, vars)
	if strings.Join(got, ",") != "suffix2,td" {
		t.Errorf("got %v, want [suffix2 td]", got)
	}
}

func TestExpandNamespacesOnlyTouchesTheNamespaceForm(t *testing.T) {
	got, err := expandNamespaces(`[$td + "/ns/${namespace:ns-client}/sa/curl"]`, "a1b2c3d4")
	if want := `[$td + "/ns/ns-client-a1b2c3d4/sa/curl"]`; err != nil || got != want {
		t.Errorf("got %q, %v; want %q", got, err, want)
	}
	if _, err := expandNamespaces(`"${namespace:$x}"`, "a1b2c3d4"); err == nil {
		t.Error("a variable inside ${namespace:...} must fail")
	}
}
