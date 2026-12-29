package domain

import (
	"maglane/internal/instanceid"
	"testing"
)

func TestRotatingProxyBeforeSaveUsesInstanceIdentity(t *testing.T) {
	t.Setenv("MAGLANE_INSTANCE_ID", "test-rotator")
	instanceid.ResetForTests()
	t.Cleanup(instanceid.ResetForTests)

	var proxy RotatingProxy
	if err := proxy.BeforeSave(nil); err != nil {
		t.Fatal(err)
	}
	if proxy.InstanceID != "test-rotator" || proxy.InstanceName != "test-rotator" {
		t.Fatalf("instance ID = %q, name = %q", proxy.InstanceID, proxy.InstanceName)
	}
}
