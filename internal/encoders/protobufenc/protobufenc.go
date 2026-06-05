// Package protobufenc encodes values as protobuf with the Confluent wire format.
package protobufenc

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/bufbuild/protocompile"
	"github.com/harundurmus/kseed/internal/schema"
	protopkg "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type Encoder struct {
	md protoreflect.MessageDescriptor
}

// New compiles protoText in memory and locates the named top-level message.
func New(protoText, messageName string) (*Encoder, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{
				"schema.proto": protoText,
			}),
		}),
	}
	files, err := compiler.Compile(context.Background(), "schema.proto")
	if err != nil {
		return nil, fmt.Errorf("compile proto: %w", err)
	}
	md := files.FindFileByPath("schema.proto").Messages().ByName(protoreflect.Name(messageName))
	if md == nil {
		return nil, fmt.Errorf("message %q not found in proto", messageName)
	}
	return &Encoder{md: md}, nil
}

func (e *Encoder) Encode(value any, _ *schema.IR, schemaID int) ([]byte, error) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("protobuf encoder expects a map value, got %T", value)
	}
	msg := dynamicpb.NewMessage(e.md)
	fields := e.md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		v, present := m[string(fd.Name())]
		if !present {
			continue
		}
		pv, err := toProtoValue(fd, v)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", fd.Name(), err)
		}
		msg.Set(fd, pv)
	}
	body, err := protopkg.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("proto marshal: %w", err)
	}
	// prefix: magic(1) + schemaID(4) + message-index varint (0x00 for first message)
	out := make([]byte, 6+len(body))
	out[0] = 0x00
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	out[5] = 0x00
	copy(out[6:], body)
	return out, nil
}

func toProtoValue(fd protoreflect.FieldDescriptor, v any) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		if n, ok := v.(int64); ok {
			return protoreflect.ValueOfInt64(n), nil
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		if n, ok := v.(int64); ok {
			return protoreflect.ValueOfInt32(int32(n)), nil
		}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if n, ok := v.(int64); ok {
			return protoreflect.ValueOfUint64(uint64(n)), nil
		}
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		if n, ok := v.(int64); ok {
			return protoreflect.ValueOfUint32(uint32(n)), nil
		}
	case protoreflect.DoubleKind, protoreflect.FloatKind:
		if f, ok := v.(float64); ok {
			return protoreflect.ValueOfFloat64(f), nil
		}
	case protoreflect.BoolKind:
		if b, ok := v.(bool); ok {
			return protoreflect.ValueOfBool(b), nil
		}
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(fmt.Sprint(v)), nil
	}
	return protoreflect.Value{}, fmt.Errorf("unsupported kind %s for value %T", fd.Kind(), v)
}
