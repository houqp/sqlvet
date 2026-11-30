package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVetWithoutSchema(t *testing.T) {
	projectRoot := t.TempDir()
	files := map[string]string{
		"go.mod":  "module example.com/no-schema\n\ngo 1.16\n",
		"main.go": "package main\nfunc main() {}\n",
	}
	for name, contents := range files {
		if err := os.WriteFile(filepath.Join(projectRoot, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	sqlVet, err := NewSQLVet(projectRoot, false)
	if err != nil {
		t.Fatal(err)
	}
	sqlVet.Vet()
}
