package cucm

import (
	"errors"
	"testing"
)

// address is tested from inside the package: its result is where the credentials go, and a table of
// host names cannot be observed through the network without resolving real DNS names.

func TestAddress_Table_DecidesWhereCredentialsGo(t *testing.T) {
	// Catches: a node name from the Publisher's answer that leads the login to a foreign host
	// (suffix match without the dot, bare domain, a part of the name that is a path or a port),
	// an IP node that is trusted, a domain derived from an IP Publisher, a lost case-insensitive
	// match, and an override that stops winning.
	const refused = ""
	cases := []struct {
		name      string
		publisher string
		suffix    string
		overrides map[string]string
		node      string
		want      string // the host, or refused
	}{
		// 1. overrides win
		{"override-wins-inside-domain", "cucm1.example.test", "", map[string]string{"cucm2": "203.0.113.9"}, "cucm2", "203.0.113.9"},
		{"override-wins-outside-domain", "cucm1.example.test", "", map[string]string{"evil.example.com": "203.0.113.8"}, "evil.example.com", "203.0.113.8"},
		{"override-wins-for-an-ip-node", "cucm1.example.test", "", map[string]string{"192.0.2.5": "192.0.2.6"}, "192.0.2.5", "192.0.2.6"},

		// 2. node equal to the Publisher
		{"publisher-ip-equals-node-ip", "198.51.100.3", "", nil, "198.51.100.3", "198.51.100.3"},
		{"publisher-fqdn-equals-node-fqdn", "cucm1.example.test", "", nil, "cucm1.example.test", "cucm1.example.test"},
		{"publisher-fqdn-equals-node-case-insensitive", "cucm1.example.test", "", nil, "CUCM1.EXAMPLE.TEST", "cucm1.example.test"},
		{"publisher-equals-node-even-with-foreign-suffix", "cucm1.a.test", "b.test", nil, "cucm1.a.test", "cucm1.a.test"},

		// 3. IPv4 Publisher, short node
		{"ip-publisher-short-node-without-suffix", "198.51.100.3", "", nil, "cucm2", "cucm2"},
		{"ip-publisher-short-node-with-suffix", "198.51.100.3", "x.test", nil, "cucm2", "cucm2.x.test"},

		// 4. dotted node and the suffix
		{"dotted-node-refused-without-suffix", "198.51.100.3", "", nil, "cucm2.x.test", refused},
		{"dotted-node-accepted-with-matching-suffix", "198.51.100.3", "x.test", nil, "cucm2.x.test", "cucm2.x.test"},
		{"dotted-node-refused-with-other-suffix", "198.51.100.3", "y.test", nil, "cucm2.x.test", refused},
		{"deeper-subdomain-inside-suffix-accepted", "198.51.100.3", "x.test", nil, "cucm2.sub.x.test", "cucm2.sub.x.test"},
		{"suffix-compare-ignores-case", "198.51.100.3", "EXAMPLE.TEST", nil, "cucm2.example.test", "cucm2.example.test"},

		// 5. IP nodes
		{"ip-node-refused-with-fqdn-publisher", "cucm1.example.test", "", nil, "192.0.2.5", refused},
		{"ip-node-refused-even-with-suffix", "cucm1.example.test", "example.test", nil, "192.0.2.5", refused},
		{"ip-node-refused-with-ip-publisher", "198.51.100.3", "x.test", nil, "198.51.100.4", refused},

		// 6. IPv6 Publisher
		{"ipv6-publisher-equals-node", "2001:db8::1", "", nil, "2001:db8::1", "2001:db8::1"},
		{"ipv6-publisher-equals-node-case-insensitive", "2001:DB8::1", "", nil, "2001:db8::1", "2001:DB8::1"},
		{"ipv6-publisher-short-node-without-suffix", "2001:db8::1", "", nil, "cucm2", "cucm2"},
		{"ipv6-publisher-short-node-with-suffix", "2001:db8::1", "x.test", nil, "cucm2", "cucm2.x.test"},
		{"ipv6-other-node-refused", "2001:db8::1", "x.test", nil, "2001:db8::2", refused},

		// 7. short Publisher
		{"short-publisher-accepts-short-node", "cucm1", "", nil, "cucm2", "cucm2"},
		{"short-publisher-refuses-dotted-node", "cucm1", "", nil, "cucm2.x.test", refused},

		// 8. the Publisher's own domain
		{"domain-of-publisher-short-node", "cucm1.example.test", "", nil, "cucm2", "cucm2.example.test"},
		{"domain-of-publisher-fqdn-node", "cucm1.example.test", "", nil, "cucm2.example.test", "cucm2.example.test"},
		{"suffix-replaces-the-publisher-domain-for-short-node", "cucm1.a.test", "b.test", nil, "cucm2", "cucm2.b.test"},
		{"suffix-replaces-the-publisher-domain-for-fqdn-node", "cucm1.a.test", "b.test", nil, "cucm2.a.test", refused},

		// 9. refused names
		{"foreign-domain", "cucm1.example.test", "", nil, "evil.example.com", refused},
		{"suffix-without-the-dot", "cucm1.example.test", "", nil, "cucm2.evilexample.test", refused},
		{"bare-domain", "cucm1.example.test", "", nil, "example.test", refused},
		{"domain-hidden-in-a-longer-name", "cucm1.example.test", "", nil, "cucm2.example.test.evil.test", refused},
		{"slash-in-name", "cucm1.example.test", "", nil, "a/b", refused},
		{"slash-and-domain", "cucm1.example.test", "", nil, "evil.test/.example.test", refused},
		{"userinfo-in-name", "cucm1.example.test", "", nil, "cucm2@evil.test", refused},
		{"port-in-name", "cucm1.example.test", "", nil, "cucm2:8443", refused},
		{"empty", "cucm1.example.test", "", nil, "", refused},
		{"only-whitespace", "cucm1.example.test", "", nil, " ", refused},
		{"leading-dot", "cucm1.example.test", "", nil, ".example.test", refused},
		{"leading-hyphen", "cucm1.example.test", "", nil, "-cucm2", refused},
		{"non-ascii-digit", "cucm1.example.test", "", nil, "cucm２", refused},
		{"trailing-newline", "cucm1.example.test", "", nil, "cucm2\n", refused},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client := &Client{publisher: c.publisher, dnsSuffix: c.suffix, overrides: c.overrides}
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
