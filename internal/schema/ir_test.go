package schema

import "testing"

func TestFieldKindString(t *testing.T) {
	cases := map[Kind]string{
		KindObject: "object",
		KindArray:  "array",
		KindString: "string",
		KindInt:    "int",
		KindFloat:  "float",
		KindBool:   "bool",
		KindNull:   "null",
	}
	for k, want := range cases {
		if got := k.String(); got != want {
			t.Errorf("Kind(%d).String() = %q, want %q", k, got, want)
		}
	}
}
