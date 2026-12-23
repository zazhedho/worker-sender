package architecture

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const modulePath = "worker-sender"

var knownLayers = map[string]bool{
	"app": true, "architecture": true, "config": true, "consumer": true, "domain": true,
	"handlers": true, "infrastructure": true, "repositories": true, "services": true, "testutil": true,
}

func TestInternalLayersAreKnown(t *testing.T) {
	entries, err := os.ReadDir(filepath.Join("..", "..", "internal"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() && !knownLayers[entry.Name()] {
			t.Errorf("internal/%s is an unknown layer", entry.Name())
		}
	}
}

func TestNoPanicOrFatalOutsideCmd(t *testing.T) {
	repoFiles(t, func(name string, data []byte) {
		if strings.HasPrefix(name, "cmd/") {
			return
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, data, 0)
		if err != nil {
			t.Errorf("parse %s: %v", name, err)
			return
		}
		checkNoPanicOrFatal(t, name, file)
	})
}

func checkNoPanicOrFatal(t *testing.T, name string, file *ast.File) {
	t.Helper()
	imports := importNames(file)
	ast.Inspect(file, func(node ast.Node) bool {
		checkForbiddenCall(t, name, imports, node)
		return true
	})
}

func checkForbiddenCall(t *testing.T, name string, imports map[string]string, node ast.Node) {
	call, ok := node.(*ast.CallExpr)
	if !ok {
		return
	}
	if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "panic" {
		t.Errorf("%s calls panic outside cmd/", name)
		return
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	pkg, ok := selector.X.(*ast.Ident)
	if !ok {
		return
	}
	packageName := imports[pkg.Name]
	isFatalLog := packageName == "log" && strings.HasPrefix(selector.Sel.Name, "Fatal")
	isExit := packageName == "os" && selector.Sel.Name == "Exit"
	if isFatalLog || isExit {
		t.Errorf("%s calls %s.%s outside cmd/", name, packageName, selector.Sel.Name)
	}
}

func TestNoPackageLevelConnections(t *testing.T) {
	banned := map[string]bool{"sql.DB": true, "gorm.DB": true, "amqp.Connection": true, "amqp.Channel": true}
	repoFiles(t, func(name string, data []byte) {
		file, err := parser.ParseFile(token.NewFileSet(), name, data, 0)
		if err != nil {
			t.Errorf("parse %s: %v", name, err)
			return
		}
		for _, decl := range file.Decls {
			vars, ok := decl.(*ast.GenDecl)
			if !ok || vars.Tok != token.VAR {
				continue
			}
			for _, spec := range vars.Specs {
				value := spec.(*ast.ValueSpec)
				if connection := connectionType(value.Type); banned[connection] {
					t.Errorf("%s declares package-level %s", name, connection)
				}
			}
		}
	})
}

func TestCommentsAreShort(t *testing.T) {
	repoFiles(t, func(name string, data []byte) {
		file, err := parser.ParseFile(token.NewFileSet(), name, data, parser.ParseComments)
		if err != nil {
			t.Errorf("parse %s: %v", name, err)
			return
		}
		for _, group := range file.Comments {
			if commentLineCount(group) > 2 {
				t.Errorf("%s has a comment longer than two lines", name)
			}
		}
	})
}

func commentLineCount(group *ast.CommentGroup) int {
	lines := 0
	for _, comment := range group.List {
		for _, line := range strings.Split(comment.Text, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "//go:") || strings.HasPrefix(line, "//nolint") {
				continue
			}
			lines++
		}
	}
	return lines
}

func TestArchitectureImportRules(t *testing.T) {
	root := filepath.Join("..", "..")
	repo := os.DirFS(root)
	err := fs.WalkDir(repo, "internal", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			return nil
		}
		source, err := fs.ReadFile(repo, name)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, source, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range file.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			if violatesImportRule(path.Dir(name), importPath) {
				t.Errorf("%s imports forbidden dependency %s", name, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func violatesImportRule(dir, importPath string) bool {
	internal, isInternal := strings.CutPrefix(importPath, modulePath+"/")
	if !isInternal {
		return underTree(dir, "internal/domain") && !isStdlib(importPath)
	}
	return violatesInternalImport(dir, internal)
}

func violatesInternalImport(dir, internal string) bool {
	if underTree(dir, "internal/domain") && !strings.HasPrefix(internal, "internal/domain") {
		return true
	}
	if violatesInfrastructureImport(dir, internal) || violatesConsumerModuleImport(dir, internal) {
		return true
	}
	if underTree(dir, "internal/consumer") && strings.HasPrefix(internal, "internal/app") {
		return true
	}
	return violatesLayerImport(dir, internal)
}

func violatesInfrastructureImport(dir, internal string) bool {
	if !underTree(dir, "internal/infrastructure") {
		return false
	}
	for _, prefix := range []string{"internal/domain", "internal/services", "internal/handlers", "internal/repositories", "internal/consumer", "internal/app"} {
		if strings.HasPrefix(internal, prefix) {
			return true
		}
	}
	return false
}

func violatesConsumerModuleImport(dir, internal string) bool {
	if !underTree(dir, "internal/consumer/module") {
		return false
	}
	for _, prefix := range []string{"internal/domain", "internal/services", "internal/repositories", "internal/handlers", "internal/infrastructure", "internal/app"} {
		if strings.HasPrefix(internal, prefix) {
			return true
		}
	}
	return false
}

func violatesLayerImport(dir, internal string) bool {
	forbidden := map[string][]string{
		"internal/services":     {"internal/infrastructure", "internal/repositories", "internal/handlers", "internal/consumer", "internal/app", "internal/config"},
		"internal/handlers":     {"internal/services", "internal/repositories", "internal/infrastructure", "internal/consumer", "internal/app", "internal/config"},
		"internal/repositories": {"internal/services", "internal/handlers", "internal/infrastructure", "internal/consumer", "internal/app", "internal/config"},
		"internal/config":       {"internal/domain", "internal/services", "internal/handlers", "internal/repositories", "internal/infrastructure", "internal/consumer", "internal/app"},
		"internal/app":          {"internal/domain", "internal/services", "internal/repositories", "internal/handlers"},
	}
	if underTree(dir, "internal/domain") && !strings.HasPrefix(internal, "internal/domain") {
		return true
	}
	if underTree(dir, "internal/infrastructure") && (strings.HasPrefix(internal, "internal/domain") || strings.HasPrefix(internal, "internal/services") || strings.HasPrefix(internal, "internal/handlers") || strings.HasPrefix(internal, "internal/repositories") || strings.HasPrefix(internal, "internal/consumer") || strings.HasPrefix(internal, "internal/app")) {
		return true
	}
	if underTree(dir, "internal/consumer/module") && (strings.HasPrefix(internal, "internal/domain") || strings.HasPrefix(internal, "internal/services") || strings.HasPrefix(internal, "internal/repositories") || strings.HasPrefix(internal, "internal/handlers") || strings.HasPrefix(internal, "internal/infrastructure") || strings.HasPrefix(internal, "internal/app")) {
		return true
	}
	if underTree(dir, "internal/consumer") && strings.HasPrefix(internal, "internal/app") {
		return true
	}
	for tree, prefixes := range forbidden {
		if underTree(dir, tree) {
			for _, prefix := range prefixes {
				if strings.HasPrefix(internal, prefix) {
					return true
				}
			}
		}
	}
	return false
}

func TestCommandImportsOnlyApp(t *testing.T) {
	root := filepath.Join("..", "..", "cmd")
	if _, err := os.Stat(root); err != nil {
		t.Fatal(err)
	}
	err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return walkErr
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range file.Imports {
			importPath, _ := strconv.Unquote(imp.Path.Value)
			if internal, ok := strings.CutPrefix(importPath, modulePath+"/"); ok && internal != "internal/app" {
				t.Errorf("%s imports %s; cmd may import only internal/app", name, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestConsumerRootAndModuleShape(t *testing.T) {
	repo := os.DirFS(filepath.Join("..", ".."))
	names := fileNames(t, repo, "internal/consumer")
	for _, name := range names {
		if strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go") && name != "modules.go" {
			t.Errorf("internal/consumer/%s belongs in a module folder", name)
		}
	}
	checkModulesList(t, readFile(t, repo, "internal/consumer/modules.go"))
	for _, entry := range mustReadDir(t, repo, "internal/consumer") {
		checkConsumerModuleShape(t, repo, entry)
	}
}

func checkConsumerModuleShape(t *testing.T, repo fs.FS, entry fs.DirEntry) {
	t.Helper()
	if !entry.IsDir() || entry.Name() == "module" {
		return
	}
	dir := path.Join("internal/consumer", entry.Name())
	moduleFiles := fileNames(t, repo, dir)
	for _, required := range []string{"wire.go", "register.go", "module_test.go"} {
		if !contains(moduleFiles, required) {
			t.Errorf("%s requires %s", dir, required)
		}
	}
	if source, err := fs.ReadFile(repo, path.Join(dir, "register.go")); err == nil && !hasRegister(source) {
		t.Errorf("%s/register.go must export func Register(module.Deps) error", dir)
	}
}

func checkModulesList(t *testing.T, source []byte) {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "modules.go", source, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range file.Decls {
		list, found := modulesList(decl)
		if !found {
			continue
		}
		if list == nil || types.ExprString(list.Type) != "[]module.Entry" {
			t.Fatal("modules must be a static []module.Entry")
		}
		for _, item := range list.Elts {
			if !moduleEntryValid(item) {
				t.Error("module entries must use consumer<name>.Register")
			}
		}
		return
	}
	t.Fatal("modules.go must declare var modules = []module.Entry{}")
}

func modulesList(decl ast.Decl) (*ast.CompositeLit, bool) {
	vars, ok := decl.(*ast.GenDecl)
	if !ok || vars.Tok != token.VAR {
		return nil, false
	}
	for _, spec := range vars.Specs {
		value := spec.(*ast.ValueSpec)
		if len(value.Names) != 1 || value.Names[0].Name != "modules" || len(value.Values) != 1 {
			continue
		}
		list, ok := ast.Unparen(value.Values[0]).(*ast.CompositeLit)
		return list, ok
	}
	return nil, false
}

func moduleEntryValid(expr ast.Expr) bool {
	entry, ok := ast.Unparen(expr).(*ast.CompositeLit)
	if !ok {
		return false
	}
	var name, register string
	for _, field := range entry.Elts {
		pair, ok := field.(*ast.KeyValueExpr)
		if !ok {
			return false
		}
		switch types.ExprString(pair.Key) {
		case "Name":
			name, _ = strconv.Unquote(types.ExprString(ast.Unparen(pair.Value)))
		case "Register":
			register = types.ExprString(ast.Unparen(pair.Value))
		}
	}
	return name != "" && register == "consumer"+name+".Register"
}

func hasRegister(source []byte) bool {
	file, err := parser.ParseFile(token.NewFileSet(), "register.go", source, 0)
	if err != nil {
		return false
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "Register" || fn.Recv != nil || fn.Type.Params.NumFields() != 1 || fn.Type.Results.NumFields() != 1 {
			continue
		}
		return types.ExprString(ast.Unparen(fn.Type.Params.List[0].Type)) == "module.Deps" && types.ExprString(ast.Unparen(fn.Type.Results.List[0].Type)) == "error"
	}
	return false
}

func repoFiles(t *testing.T, visit func(string, []byte)) {
	t.Helper()
	repo := os.DirFS(filepath.Join("..", ".."))
	err := fs.WalkDir(repo, ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if name == ".git" || name == ".worktrees" || name == "vendor" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		data, err := fs.ReadFile(repo, name)
		if err != nil {
			return err
		}
		visit(name, data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func importNames(file *ast.File) map[string]string {
	imports := make(map[string]string)
	for _, spec := range file.Imports {
		name, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		local := path.Base(name)
		if spec.Name != nil {
			local = spec.Name.Name
		}
		imports[local] = name
	}
	return imports
}

func connectionType(expr ast.Expr) string {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	name, ok := selector.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return name.Name + "." + selector.Sel.Name
}

func isStdlib(importPath string) bool {
	first, _, _ := strings.Cut(importPath, "/")
	return !strings.Contains(first, ".")
}

func underTree(dir, tree string) bool { return dir == tree || strings.HasPrefix(dir, tree+"/") }

func fileNames(t *testing.T, repo fs.FS, dir string) []string {
	t.Helper()
	var names []string
	for _, entry := range mustReadDir(t, repo, dir) {
		if !entry.IsDir() {
			names = append(names, entry.Name())
		}
	}
	return names
}

func mustReadDir(t *testing.T, repo fs.FS, dir string) []fs.DirEntry {
	t.Helper()
	entries, err := fs.ReadDir(repo, dir)
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func readFile(t *testing.T, repo fs.FS, name string) []byte {
	t.Helper()
	data, err := fs.ReadFile(repo, name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func TestArchitectureRuleHelpers(t *testing.T) {
	if !underTree("internal/consumer/email", "internal/consumer") || isStdlib("github.com/gin-gonic/gin") || !isStdlib("net/http") {
		t.Fatal("architecture helpers misclassified paths or imports")
	}
}
