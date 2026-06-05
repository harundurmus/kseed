package runner

import (
	"bytes"
	"text/template"
)

type keyTemplate struct {
	tmpl *template.Template // nil when the key spec is empty
}

func newKeyTemplate(spec string) (keyTemplate, error) {
	if spec == "" {
		return keyTemplate{}, nil
	}
	t, err := template.New("key").Parse(spec)
	if err != nil {
		return keyTemplate{}, err
	}
	return keyTemplate{tmpl: t}, nil
}

func (k keyTemplate) render(value any) ([]byte, error) {
	if k.tmpl == nil {
		return nil, nil
	}
	var buf bytes.Buffer
	if err := k.tmpl.Execute(&buf, value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
