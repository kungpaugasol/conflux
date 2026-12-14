package persistence_test

import (
	"os"
	"path/filepath"
)

func filepathGlob(dir string) ([]string, error) {
	return filepath.Glob(filepath.Join(dir, "wal-*.log"))
}

func osReadFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}
