package pluginlobster

import (
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/opencharly/plugin-lobster/candy/plugin-lobster/params"
)

// TestParamsYamlTagsMatchTheJsonKeys proves the projection's yaml tags track the wire
// keys: an upstream camelCase key populates the field its json tag names. Without the
// yaml tags the struct answers only its lowercased Go field name, so this test fails.
func TestParamsYamlTagsMatchTheJsonKeys(t *testing.T) {
	var obj params.LobsterApprovalObject
	if err := yaml.Unmarshal([]byte("initiatedBy: alice\nrequiredApprover: bob\n"), &obj); err != nil {
		t.Fatalf("yaml.Unmarshal: %v", err)
	}
	if obj.InitiatedBy != "alice" || obj.RequiredApprover != "bob" {
		t.Fatalf("yaml tags do not track the json keys: got %+v", obj)
	}
}
