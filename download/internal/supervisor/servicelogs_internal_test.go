package supervisor

import (
	"reflect"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

func configured(names ...string) []config.Service {
	services := make([]config.Service, len(names))
	for index, name := range names {
		services[index].Name = name
	}
	return services
}

func TestMissingServices_Cases_ReturnTheConfiguredNamesThatAreNotOffered(t *testing.T) {
	// Catches: a comparison that ignores case or trims (the names must be exact), an order taken
	// from the offered list, a result that holds an offered name, and a nil/empty confusion for
	// "nothing missing" (the caller ranges over the result, so only the content counts).
	cases := []struct {
		name       string
		configured []config.Service
		offered    []string
		want       []string
	}{
		{"all-offered", configured("A", "B"), []string{"B", "A", "C"}, nil},
		{"none-offered", configured("A", "B"), []string{"C"}, []string{"A", "B"}},
		{"configuration-order-not-offered-order", configured("A", "B", "C"), []string{"C", "A"}, []string{"B"}},
		{"two-missing-in-configuration-order", configured("Z", "A", "M"), []string{"A"}, []string{"Z", "M"}},
		{"case-differs", configured("Cisco Tomcat"), []string{"cisco tomcat"}, []string{"Cisco Tomcat"}},
		{"padding-differs", configured("A"), []string{" A"}, []string{"A"}},
		{"nothing-configured", nil, []string{"A"}, nil},
		{"nothing-offered", configured("A"), nil, []string{"A"}},
		{"both-empty", nil, nil, nil},
		{"substring-is-not-offered", configured("Cisco CallManager"), []string{"Cisco CallManager Cdr"}, []string{"Cisco CallManager"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := missingServices(c.configured, c.offered)
			if len(got) != len(c.want) || (len(got) > 0 && !reflect.DeepEqual(got, c.want)) {
				t.Fatalf("missingServices = %q, want %q", got, c.want)
			}
		})
	}
}
