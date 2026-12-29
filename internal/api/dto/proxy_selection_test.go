package dto

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestBulkProxyRequestsUseFlatSelectionFields(t *testing.T) {
	const payload = `{"proxies":[17],"filter":true,"socks5":true,"minHealthSocks5":40,"states":["paused"],"tagIds":[3],"scope":"selected","outputFormat":"csv"}`
	var deletion DeleteSettings
	var export ExportSettings
	for _, request := range []any{&deletion, &export} {
		if err := json.Unmarshal([]byte(payload), request); err != nil {
			t.Fatal(err)
		}
	}
	want := ProxySelection{
		Proxies: []uint{17}, Filter: true, Socks5: true, MinHealthSOCKS5: 40,
		States: []string{"paused"}, TagIDs: []uint64{3},
	}
	if deletion.Scope != "selected" || !reflect.DeepEqual(deletion.ProxySelection, want) {
		t.Fatalf("decoded deletion = %+v", deletion)
	}
	if export.OutputFormat != "csv" || !reflect.DeepEqual(export.ProxySelection, want) {
		t.Fatalf("decoded export = %+v", export)
	}
}
