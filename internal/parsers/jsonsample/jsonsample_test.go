package jsonsample

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseFlatObject(t *testing.T) {
	raw := []byte(`{"id": 1, "name": "ada", "active": true, "score": 1.5}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if ir.Root.Kind != schema.KindObject {
		t.Fatalf("root kind = %v, want object", ir.Root.Kind)
	}
	kinds := map[string]schema.Kind{}
	for _, f := range ir.Root.Children {
		kinds[f.Name] = f.Kind
	}
	if kinds["id"] != schema.KindInt {
		t.Errorf("id kind = %v, want int", kinds["id"])
	}
	if kinds["name"] != schema.KindString {
		t.Errorf("name kind = %v, want string", kinds["name"])
	}
	if kinds["active"] != schema.KindBool {
		t.Errorf("active kind = %v, want bool", kinds["active"])
	}
	if kinds["score"] != schema.KindFloat {
		t.Errorf("score kind = %v, want float", kinds["score"])
	}
}

func TestParseNestedAndArray(t *testing.T) {
	raw := []byte(`{"user": {"email": "a@b.com"}, "tags": ["x", "y"]}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	var user, tags *schema.Field
	for _, f := range ir.Root.Children {
		switch f.Name {
		case "user":
			user = f
		case "tags":
			tags = f
		}
	}
	if user == nil || user.Kind != schema.KindObject || len(user.Children) != 1 {
		t.Fatalf("user not parsed as object with one child: %+v", user)
	}
	if tags == nil || tags.Kind != schema.KindArray || tags.Element == nil {
		t.Fatalf("tags not parsed as array with element: %+v", tags)
	}
	if tags.Element.Kind != schema.KindString {
		t.Errorf("tags element kind = %v, want string", tags.Element.Kind)
	}
}

func TestParseRejectsNonObjectRoot(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`[1,2,3]`)); err == nil {
		t.Error("expected error for non-object root")
	}
}

func TestParseRejectsInvalidJSON(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`{not json`)); err == nil {
		t.Error("expected error for invalid JSON")
	}
}
