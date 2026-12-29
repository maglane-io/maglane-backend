package geolite

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// writeTestDatabases puts a country and an ASN database into the GeoLite data
// directory below dir. Every IPv4 address is in the given country and in a
// hosting network, so type estimation needs no DNS lookup.
func writeTestDatabases(t *testing.T, dir, country string) {
	t.Helper()
	for name, data := range testDatabases(country) {
		path := filepath.Join(dir, GeoLiteFilePath(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func testDatabases(country string) map[string][]byte {
	return map[string][]byte{
		GeoLiteCountryFileName: testMMDB("GeoLite2-Country", map[string]any{
			"country": map[string]any{"iso_code": "XX", "names": map[string]any{"en": country}},
		}),
		GeoLiteASNFileName: testMMDB("GeoLite2-ASN", map[string]any{
			"autonomous_system_number":       uint32(63949),
			"autonomous_system_organization": "Example Hosting",
		}),
	}
}

// testMMDB encodes a MaxMind DB whose single tree node maps every IPv4 address
// to one record. See https://maxmind.github.io/MaxMind-DB/.
func testMMDB(databaseType string, record map[string]any) []byte {
	const nodeCount, separator = 1, 16
	dataPointer := []byte{0, 0, nodeCount + separator}
	data := slices.Concat(dataPointer, dataPointer, make([]byte, separator))
	data = appendMMDBValue(data, record)
	data = append(data, "\xAB\xCD\xEFMaxMind.com"...)
	return appendMMDBValue(data, map[string]any{
		"binary_format_major_version": uint16(2),
		"binary_format_minor_version": uint16(0),
		"build_epoch":                 uint64(1),
		"database_type":               databaseType,
		"ip_version":                  uint16(4),
		"node_count":                  uint32(nodeCount),
		"record_size":                 uint16(24),
	})
}

func appendMMDBValue(data []byte, value any) []byte {
	control := func(kind, size int) {
		sizeBits := min(size, 29)
		if kind > 7 {
			data = append(data, byte(sizeBits), byte(kind-7))
		} else {
			data = append(data, byte(kind<<5|sizeBits))
		}
		if size >= 29 {
			data = append(data, byte(size-29))
		}
	}
	switch value := value.(type) {
	case string:
		control(2, len(value))
		data = append(data, value...)
	case uint16:
		control(5, 2)
		data = binary.BigEndian.AppendUint16(data, value)
	case uint32:
		control(6, 4)
		data = binary.BigEndian.AppendUint32(data, value)
	case uint64:
		control(9, 8)
		data = binary.BigEndian.AppendUint64(data, value)
	case map[string]any:
		control(7, len(value))
		for key, item := range value {
			data = appendMMDBValue(data, key)
			data = appendMMDBValue(data, item)
		}
	}
	return data
}
