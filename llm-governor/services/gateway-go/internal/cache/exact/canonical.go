package exact

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Canonicalize parses a single JSON value and writes a deterministic encoding:
// object keys are sorted, insignificant whitespace is removed, and numbers are
// normalized without losing JSON-semantic meaning. Whitespace inside strings is
// preserved because it is JSON-significant.
func Canonicalize(data []byte) ([]byte, error) {
	value, err := decodeJSONStrict(data)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeCanonical(&buf, value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeJSONStrict(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("canonical JSON: multiple values")
		}
		return nil, err
	}
	return value, nil
}

func writeCanonical(buf *bytes.Buffer, value any) error {
	switch typed := value.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if typed {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return err
		}
		buf.Write(encoded)
	case json.Number:
		normalized, err := canonicalNumber(typed.String())
		if err != nil {
			return err
		}
		buf.WriteString(normalized)
	case float64:
		normalized, err := canonicalNumber(strconv.FormatFloat(typed, 'g', -1, 64))
		if err != nil {
			return err
		}
		buf.WriteString(normalized)
	case []any:
		buf.WriteByte('[')
		for i, item := range typed {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			encodedKey, err := json.Marshal(key)
			if err != nil {
				return err
			}
			buf.Write(encodedKey)
			buf.WriteByte(':')
			if err := writeCanonical(buf, typed[key]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("canonical JSON: unsupported value type %T", value)
	}
	return nil
}

func canonicalNumber(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("canonical JSON: empty number")
	}
	if !strings.ContainsAny(raw, ".eE") {
		negative := strings.HasPrefix(raw, "-")
		digits := strings.TrimPrefix(raw, "-")
		digits = strings.TrimLeft(digits, "0")
		if digits == "" {
			return "0", nil
		}
		if negative {
			return "-" + digits, nil
		}
		return digits, nil
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsInf(parsed, 0) || math.IsNaN(parsed) {
		// Extreme exponents remain valid JSON; keep the original token so the
		// canonical form stays valid and idempotent.
		return raw, nil
	}
	if parsed == 0 {
		return "0", nil
	}
	return strconv.FormatFloat(parsed, 'g', -1, 64), nil
}

func writeCanonicalValue(buf *bytes.Buffer, value any) error {
	return writeCanonical(buf, value)
}
