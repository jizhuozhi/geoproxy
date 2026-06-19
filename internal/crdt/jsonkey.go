package crdt

import (
	"strconv"
	"strings"
)

// jsonKey encodes (kind, key, field) into a unique string usable as a
// JSON map key. Format:
//
//	"<kind>|<lenKey>|<key><field>"
//
// where lenKey is the byte length of key (decimal). Field is the
// remainder after key. This keeps the key opaque (any bytes allowed)
// while remaining single-pass parseable.
func jsonKey(kind MetaKind, key, field string) string {
	var sb strings.Builder
	sb.Grow(8 + len(key) + len(field))
	sb.WriteString(strconv.Itoa(int(kind)))
	sb.WriteByte('|')
	sb.WriteString(strconv.Itoa(len(key)))
	sb.WriteByte('|')
	sb.WriteString(key)
	sb.WriteString(field)
	return sb.String()
}

func parseJSONKey(s string) (metaKey, bool) {
	bar1 := strings.IndexByte(s, '|')
	if bar1 < 0 {
		return metaKey{}, false
	}
	kindNum, err := strconv.Atoi(s[:bar1])
	if err != nil {
		return metaKey{}, false
	}
	rest := s[bar1+1:]
	bar2 := strings.IndexByte(rest, '|')
	if bar2 < 0 {
		return metaKey{}, false
	}
	keyLen, err := strconv.Atoi(rest[:bar2])
	if err != nil {
		return metaKey{}, false
	}
	body := rest[bar2+1:]
	if keyLen > len(body) {
		return metaKey{}, false
	}
	return metaKey{
		Key:   body[:keyLen],
		Field: body[keyLen:],
		Kind:  MetaKind(kindNum),
	}, true
}
