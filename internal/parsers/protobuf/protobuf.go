// Package protobuf parses a .proto file into schema.IR using protocompile.
package protobuf

import (
	"context"
	"fmt"

	"github.com/bufbuild/protocompile"
	"github.com/harundurmus/kseed/internal/schema"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Parser struct{}

func init() { schema.Register("protobuf", Parser{}) }

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{
				"schema.proto": string(raw),
			}),
		}),
	}
	files, err := compiler.Compile(context.Background(), "schema.proto")
	if err != nil {
		return nil, fmt.Errorf("compile proto: %w", err)
	}
	msgs := files.FindFileByPath("schema.proto").Messages()
	if msgs.Len() == 0 {
		return nil, fmt.Errorf("no message defined in proto")
	}
	md := msgs.Get(0)
	root := &schema.Field{Name: string(md.Name()), Kind: schema.KindObject}
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		root.Children = append(root.Children, fieldFromDescriptor(fd))
	}
	return &schema.IR{Root: root}, nil
}

func fieldFromDescriptor(fd protoreflect.FieldDescriptor) *schema.Field {
	if fd.IsList() {
		return &schema.Field{Name: string(fd.Name()), Kind: schema.KindArray,
			Element: &schema.Field{Kind: kindForProto(fd.Kind())}}
	}
	return &schema.Field{Name: string(fd.Name()), Kind: kindForProto(fd.Kind())}
}

func kindForProto(k protoreflect.Kind) schema.Kind {
	switch k {
	case protoreflect.Int64Kind, protoreflect.Int32Kind, protoreflect.Sint64Kind, protoreflect.Sint32Kind,
		protoreflect.Uint64Kind, protoreflect.Uint32Kind:
		return schema.KindInt
	case protoreflect.DoubleKind, protoreflect.FloatKind:
		return schema.KindFloat
	case protoreflect.BoolKind:
		return schema.KindBool
	default:
		return schema.KindString
	}
}
