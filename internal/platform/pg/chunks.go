package pg

import "strconv"

const DeleteChunkSize = 5000 // Keep large deletes under Postgres parameter limits

// Uint64ArrayLiteral formats ids as a PostgreSQL bigint[] literal ("{1,2,3}")
// so queries can bind one array parameter instead of thousands of IN placeholders.
func Uint64ArrayLiteral(ids []uint64) string {
	if len(ids) == 0 {
		return "{}"
	}
	buf := make([]byte, 0, len(ids)*10+2)
	buf = append(buf, '{')
	for i, id := range ids {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendUint(buf, id, 10)
	}
	buf = append(buf, '}')
	return string(buf)
}

// UintArrayLiteral formats ids as a PostgreSQL bigint[] literal ("{1,2,3}").
func UintArrayLiteral(ids []uint) string {
	if len(ids) == 0 {
		return "{}"
	}
	buf := make([]byte, 0, len(ids)*8+2)
	buf = append(buf, '{')
	for i, id := range ids {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendUint(buf, uint64(id), 10)
	}
	buf = append(buf, '}')
	return string(buf)
}
