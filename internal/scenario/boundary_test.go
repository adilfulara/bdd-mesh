package scenario

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// packageRoot is the import path of this package. It may import only the standard
// library and packages under this path.
const packageRoot = "github.com/adilfulara/bdd-mesh/internal/scenario"

// TestImportsOnlyStdlibAndItself keeps this package free of any domain: mesh, Kubernetes,
// Istio and godog stay out. Test files count too.
func TestImportsOnlyStdlibAndItself(t *testing.T) {
	files, internalFiles := 0, 0
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		files++
		if strings.HasPrefix(filepath.ToSlash(path), "internal/") {
			internalFiles++
		}
		for _, spec := range f.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			firstElement, _, _ := strings.Cut(imp, "/")
			stdlib := !strings.Contains(firstElement, ".")
			own := imp == packageRoot || strings.HasPrefix(imp, packageRoot+"/")
			if !stdlib && !own {
				t.Errorf(
					"%s imports %q: internal/scenario may import only the standard library and %s/...",
					path,
					imp,
					packageRoot,
				)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Fatal("parsed no Go files: the walk is broken")
	}
	if internalFiles == 0 {
		t.Fatal("parsed no file under internal/: the walk misses the subpackages")
	}
}
