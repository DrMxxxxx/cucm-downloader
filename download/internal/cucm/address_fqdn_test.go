package cucm

import (
	"errors"
	"testing"
)

// The FQDNs of the last node list change where the credentials go, so address is tested
// from inside the package, as in address_test.go.

func TestAddress_KnownFQDN_DecidesByTheRulesOfAD47b(t *testing.T) {
	// Catches: a known FQDN that is used without a domain check (the login would go to any name AST
	// reports), one that is used although the domain is unknown, one outside the domain that falls
	// back to the short name, an override or the Publisher name that loses against an FQDN, and a
	// domain taken from the wrong place. The nodes are invented.
	const refused = ""
	cases := []struct {
		name      string
		publisher string
		suffix    string
		overrides map[string]string
		known     []Node
		node      string
		want      string
	}{
		{"fqdn-inside-the-suffix-is-used", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h2", "h2.example.com"},
		{"fqdn-differs-from-name-plus-suffix", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h2", FQDN: "host-two.sub.example.com"}}, "h2", "host-two.sub.example.com"},
		{"fqdn-inside-the-domain-of-the-publisher-is-used", "p1.example.com", "", nil,
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h2", "h2.example.com"},
		{"fqdn-outside-the-suffix-is-refused", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h3", FQDN: "h3.evil.test"}}, "h3", refused},
		{"fqdn-outside-the-domain-of-the-publisher-is-refused-not-replaced-by-the-short-name", "p1.example.com", "", nil,
			[]Node{{Name: "h3", FQDN: "h3.evil.test"}}, "h3", refused},
		{"fqdn-with-the-suffix-as-a-mere-tail-is-refused", "198.51.100.3", "example.test", nil,
			[]Node{{Name: "h3", FQDN: "h3.evilexample.test"}}, "h3", refused},
		{"fqdn-equal-to-the-bare-domain-is-refused", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h3", FQDN: "example.com"}}, "h3", refused},
		{"ip-publisher-without-suffix-uses-the-short-name", "198.51.100.3", "", nil,
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h2", "h2"},
		{"short-publisher-without-suffix-uses-the-short-name", "pub", "", nil,
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h2", "h2"},
		{"node-without-fqdn-takes-the-old-rule", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h2"}}, "h2", "h2.example.com"},
		{"override-beats-the-fqdn", "198.51.100.3", "example.com", map[string]string{"h2": "203.0.113.9"},
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h2", "203.0.113.9"},
		{"publisher-name-beats-the-fqdn", "pub.example.com", "other.test", nil,
			[]Node{{Name: "pub.example.com", FQDN: "pub.other.test"}}, "pub.example.com", "pub.example.com"},
		{"node-name-match-ignores-case", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "H2", FQDN: "h2.example.com"}}, "h2", "h2.example.com"},
		{"fqdn-inside-the-domain-ignores-case", "198.51.100.3", "EXAMPLE.com", nil,
			[]Node{{Name: "h2", FQDN: "H2.Example.COM"}}, "h2", "H2.Example.COM"},
		{"other-node-is-not-affected", "198.51.100.3", "example.com", nil,
			[]Node{{Name: "h2", FQDN: "h2.example.com"}}, "h4", "h4.example.com"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client := &Client{publisher: c.publisher, dnsSuffix: c.suffix, overrides: c.overrides}
			client.rememberFQDNs(c.known)
			got, err := client.address(c.node)
			if c.want == refused {
				if !errors.Is(err, ErrProtocol) || got != "" {
					t.Fatalf("address(%q) = %q, %v; want a refusal wrapping ErrProtocol", c.node, got, err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("address(%q) = %q, %v; want %q", c.node, got, err, c.want)
			}
		})
	}
}

func TestAddress_NewNodeList_ReplacesTheKnownFQDNs(t *testing.T) {
	// Catches: FQDNs that pile up over refreshes, so that a node that left the cluster, or a name
	// that was taken over by another host, is still addressed by its old FQDN.
	client := &Client{publisher: "198.51.100.3", dnsSuffix: "example.com"}
	client.rememberFQDNs([]Node{{Name: "h2", FQDN: "old-h2.example.com"}, {Name: "h3", FQDN: "h3.example.com"}})
	client.rememberFQDNs([]Node{{Name: "h2", FQDN: "new-h2.example.com"}})
	if got, err := client.address("h2"); err != nil || got != "new-h2.example.com" {
		t.Fatalf("address(h2) = %q, %v; want the FQDN of the latest list", got, err)
	}
	client.rememberFQDNs([]Node{{Name: "h3", FQDN: "h3.evil.test"}})
	if got, err := client.address("h2"); err != nil || got != "h2.example.com" {
		t.Fatalf("address(h2) = %q, %v; want the short-name rule after h2 left the list", got, err)
	}
}

func TestAddress_NoNodeListYet_UsesTheOldRules(t *testing.T) {
	// Catches: a nil map or lock that breaks address before the first ListNodes.
	client := &Client{publisher: "198.51.100.3", dnsSuffix: "example.com"}
	if got, err := client.address("h2"); err != nil || got != "h2.example.com" {
		t.Fatalf("address(h2) = %q, %v", got, err)
	}
}
