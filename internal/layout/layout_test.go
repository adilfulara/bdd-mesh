// Package layout_test enforces one rule: a method lives in the file that declares its receiver type.
package layout_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMethodsLiveWithTheirReceiverType(t *testing.T) {
	root := "../.."
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("root %s is not the module root: %v", root, err)
	}
	fset := token.NewFileSet()
	home := map[string]string{} // "dir.Type" -> file that declares it
	var methods []*ast.FuncDecl
	var files []string // file of each method
	parsed := 0

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") ||
			strings.HasSuffix(path, "_test.go") {
			return err
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		parsed++
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, s := range d.Specs {
					if ts, ok := s.(*ast.TypeSpec); ok {
						home[filepath.Dir(path)+"."+ts.Name.Name] = path
					}
				}
			case *ast.FuncDecl:
				if d.Recv != nil {
					methods = append(methods, d)
					files = append(files, path)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// A wrong root would parse nothing and pass. Fail instead.
	if parsed == 0 || len(methods) == 0 {
		t.Fatalf("parsed %d files and %d methods: root %s is wrong", parsed, len(methods), root)
	}

	for i, m := range methods {
		name := receiverName(m.Recv.List[0].Type)
		want := home[filepath.Dir(files[i])+"."+name]
		if want != "" && want != files[i] {
			t.Errorf("%s:%d: method %s.%s is not in %s",
				files[i], fset.Position(m.Pos()).Line, name, m.Name.Name, want)
		}
	}
}

// receiverName returns the type name of a receiver such as T, *T, (*T), *(T) or T[K].
func receiverName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return receiverName(e.X)
	case *ast.StarExpr:
		return receiverName(e.X)
	case *ast.IndexExpr:
		return receiverName(e.X)
	case *ast.IndexListExpr:
		return receiverName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

func TestReceiverName(t *testing.T) {
	for _, src := range []string{"T", "*T", "(*T)", "*(T)", "((T))", "T[K]", "*T[K, V]"} {
		expr, err := parser.ParseExpr(src)
		if err != nil {
			t.Fatal(err)
		}
		if got := receiverName(expr); got != "T" {
			t.Errorf("receiverName(%s) = %q, want T", src, got)
		}
	}
}
