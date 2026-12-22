package cucm

import (
	"errors"
	"testing"
)

func TestAddress_OverrideKeyIsLowerCase_NodeInAnyCaseFindsIt(t *testing.T) {
	// Overrides are keyed in lower case, as config.Load keeps them. Catches: a lookup by the name as it
	// arrives (CUCM2 would fall through to the domain rules and be refused or resolved elsewhere), and
	// an override that is returned for another node.
	client := &Client{publisher: "cucm1.example.test", overrides: map[string]string{"cucm2": "203.0.113.9"}}
	for _, node := range []string{"cucm2", "CUCM2", "Cucm2", "cUCm2"} {
		if got, err := client.address(node); err != nil || got != "203.0.113.9" {
			t.Errorf("address(%q) = %q, %v; want the override 203.0.113.9", node, got, err)
		}
	}
	got, err := client.address("cucm3")
	if err != nil || got != "cucm3.example.test" {
		t.Errorf("address(cucm3) = %q, %v; want the domain rule cucm3.example.test", got, err)
	}
	if _, err := client.address("evil.example.com"); !errors.Is(err, ErrProtocol) {
		t.Errorf("a foreign name was not refused: %v", err)
	}
}
