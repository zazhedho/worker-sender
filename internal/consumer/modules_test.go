package consumer

import "testing"

func TestModulesListedOnce(t *testing.T) {
	seen := make(map[string]bool)
	emailCount := 0
	for _, entry := range Modules() {
		if entry.Name == "" || entry.Register == nil {
			t.Fatalf("invalid module entry: %+v", entry)
		}
		if seen[entry.Name] {
			t.Fatalf("module %q listed more than once", entry.Name)
		}
		seen[entry.Name] = true
		if entry.Name == "email" {
			emailCount++
		}
	}
	if emailCount != 1 {
		t.Fatalf("email module count = %d, want 1", emailCount)
	}
}
