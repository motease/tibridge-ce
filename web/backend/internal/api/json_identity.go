// Copyright 2026 TenSafe, Inc.

package api

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
)

// publicJSONIdentityPaths identifies explicitly declared protocol fields, not
// arbitrary JSON keys named "id". A credential can also be a substring of a
// public task/object identifier; masking that substring would change its identity.
// Free text and password fields still go through normal credential redaction.
func publicJSONIdentityPaths(payload any) map[string]string {
	paths := make(map[string]string)
	var visit func(reflect.Value, string)
	visit = func(value reflect.Value, path string) {
		for value.IsValid() {
			// A custom marshaler owns its JSON shape. Do not infer paths into it.
			if value.CanInterface() {
				if _, ok := value.Interface().(json.Marshaler); ok {
					return
				}
			}
			if value.CanAddr() && value.Addr().CanInterface() {
				if _, ok := value.Addr().Interface().(json.Marshaler); ok {
					return
				}
			}
			if value.Kind() != reflect.Pointer && value.Kind() != reflect.Interface {
				break
			}
			if value.IsNil() {
				return
			}
			value = value.Elem()
		}
		if !value.IsValid() {
			return
		}
		switch value.Kind() {
		case reflect.Struct:
			typ := value.Type()
			for i := 0; i < value.NumField(); i++ {
				field := typ.Field(i)
				if field.PkgPath != "" {
					continue
				}
				name := strings.Split(field.Tag.Get("json"), ",")[0]
				if name == "-" {
					continue
				}
				fieldPath := path
				if name != "" || !field.Anonymous {
					if name == "" {
						name = field.Name
					}
					fieldPath = jsonChildPath(path, name)
				}
				if field.Tag.Get("public") == "identifier" && value.Field(i).Kind() == reflect.String {
					paths[fieldPath] = value.Field(i).String()
				} else {
					visit(value.Field(i), fieldPath)
				}
			}
		case reflect.Slice, reflect.Array:
			// []byte is a JSON string, not an array of protocol fields.
			if value.Type().Elem().Kind() == reflect.Uint8 {
				return
			}
			for i := 0; i < value.Len(); i++ {
				visit(value.Index(i), jsonChildPath(path, strconv.Itoa(i)))
			}
		case reflect.Map:
			if value.Type().Key().Kind() != reflect.String {
				return
			}
			iter := value.MapRange()
			for iter.Next() {
				visit(iter.Value(), jsonChildPath(path, iter.Key().String()))
			}
		}
	}
	visit(reflect.ValueOf(payload), "")
	return paths
}

func jsonChildPath(parent, key string) string {
	return parent + "/" + strings.ReplaceAll(strings.ReplaceAll(key, "~", "~0"), "/", "~1")
}
