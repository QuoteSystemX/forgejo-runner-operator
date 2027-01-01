package main

import "testing"

func TestParseNamespaces(t *testing.T) {
	if got, err := parseNamespaces("ci,team"); err != nil || len(got) != 2 || got[0] != "ci" || got[1] != "team" {
		t.Errorf("parseNamespaces(ci,team) = %q, %v", got, err)
	}
	for _, s := range []string{"", "ci,", ",ci"} {
		if got, err := parseNamespaces(s); err == nil {
			t.Errorf("parseNamespaces(%q) = %q, want an error: an empty name means every namespace", s, got)
		}
	}
}
