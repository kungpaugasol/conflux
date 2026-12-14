package exact

import (
	"encoding/json"
	"testing"
)

func TestCanonicalizeWhitespaceSemantics(t *testing.T) {
	a, err := Canonicalize([]byte(` { "b" : [ 1, 2.0, {"z": true, "a": null} ], "a": "x y" } `))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Canonicalize([]byte(`{"a":"x y","b":[1,2,{"a":null,"z":true}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatalf("canonical mismatch:\n%s\n%s", a, b)
	}
	if string(a) != `{"a":"x y","b":[1,2,{"a":null,"z":true}]}` {
		t.Fatalf("unexpected canonical form: %s", a)
	}
	c, err := Canonicalize([]byte(`{"a":"x  y"}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(c) == string(a) {
		t.Fatal("whitespace inside strings must be significant")
	}
}

func TestCanonicalizeNumbers(t *testing.T) {
	pairs := [][2]string{
		{`1`, `1.0`},
		{`1e2`, `100`},
		{`-0`, `0`},
		{`0.50`, `0.5`},
		{`1.5e-1`, `0.15`},
	}
	for _, pair := range pairs {
		a, err := Canonicalize([]byte(pair[0]))
		if err != nil {
			t.Fatalf("%s: %v", pair[0], err)
		}
		b, err := Canonicalize([]byte(pair[1]))
		if err != nil {
			t.Fatalf("%s: %v", pair[1], err)
		}
		if string(a) != string(b) {
			t.Fatalf("%s -> %s, %s -> %s", pair[0], a, pair[1], b)
		}
	}
}

func TestCanonicalizeRejectsInvalid(t *testing.T) {
	for _, raw := range []string{``, `{`, `{"a":1} {"b":2}`, `[1,]`} {
		if _, err := Canonicalize([]byte(raw)); err == nil {
			t.Fatalf("expected error for %q", raw)
		}
	}
}

func FuzzCanonicalize(f *testing.F) {
	seeds := [][]byte{
		[]byte(`null`),
		[]byte(`{"z":1,"a":[true,false,{"k":"v"}]}`),
		[]byte(` [ "sp ace", 1.50, -0, 1e3 ] `),
		[]byte(`{"nested":{"b":2,"a":1}}`),
	}
	for _, seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		first, err := Canonicalize(data)
		if err != nil {
			return
		}
		second, err := Canonicalize(first)
		if err != nil {
			t.Fatalf("canonical output not valid JSON: %v output=%s", err, first)
		}
		if string(first) != string(second) {
			t.Fatalf("canonicalization not idempotent: %s vs %s", first, second)
		}
		var a, b any
		if err := json.Unmarshal(first, &a); err != nil {
			t.Fatalf("invalid output JSON: %v", err)
		}
		if err := json.Unmarshal(second, &b); err != nil {
			t.Fatalf("invalid second JSON: %v", err)
		}
	})
}
