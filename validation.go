package main

import (
	"fmt"
	"unicode/utf8"

	bolt "go.etcd.io/bbolt"
)

var writeArity = map[string]int{
	"put": 4, "put-many": 3, "put-doc": 6, "put-doc-many": 3,
	"delete": 3, "delete-many": 3, "create-bucket": 2, "delete-bucket": 2,
	"put-field": 5, "set-field": 5, "delete-field": 4,
}

func validKey(v interface{}) bool {
	s, ok := v.(string)
	return ok && len(s) > 0 && len(s) <= bolt.MaxKeySize && utf8.ValidString(s)
}

func validValue(v interface{}) bool {
	s, ok := v.(string)
	return ok && len(s) <= maxValueSize && utf8.ValidString(s)
}

// Validate the full batch before even creating its bucket.
func validateWrite(name string, args []interface{}) error {
	bad := fmt.Errorf("invalid arguments to %s", name)
	if len(args) != writeArity[name] || str(args, 0) == "" || !validKey(args[1]) {
		return bad
	}
	switch name {
	case "create-bucket", "delete-bucket":
		return nil
	case "put-doc":
		return validateDoc(args[2:])
	case "put-many", "delete-many", "put-doc-many":
		rows, ok := args[2].([]interface{})
		if !ok {
			return bad
		}
		for i, row := range rows {
			if name == "delete-many" {
				if !validKey(row) {
					return fmt.Errorf("%w at key %d", bad, i)
				}
				continue
			}
			rec, ok := row.([]interface{})
			if !ok {
				return bad
			}
			if name == "put-doc-many" {
				if err := validateDoc(rec); err != nil {
					return fmt.Errorf("document %d: %w", i, err)
				}
			} else if len(rec) != 2 || !validKey(rec[0]) || !validValue(rec[1]) {
				return fmt.Errorf("%w at pair %d", bad, i)
			}
		}
	default:
		if !validKey(args[2]) {
			return bad
		}
		for _, v := range args[3:] {
			if !validValue(v) {
				return bad
			}
		}
	}
	return nil
}

func validateDoc(rec []interface{}) error {
	if len(rec) != 4 || !validKey(rec[0]) || !validValue(rec[3]) {
		return fmt.Errorf("expected [key keys offsets body]")
	}
	if rec[1] == nil {
		if rec[2] != nil {
			return fmt.Errorf("plain document expects nil offsets")
		}
		return nil
	}
	_, err := documentFields(rec, nil)
	return err
}

func offset(v interface{}, max int) (int, bool) {
	n, ok := v.(float64)
	if !ok || n < 0 || n > float64(max) || float64(int(n)) != n {
		return 0, false
	}
	return int(n), true
}

func documentFields(rec []interface{}, body []byte) ([]rawEnvField, error) {
	keys, ok := rec[1].([]interface{})
	offs, ok2 := rec[2].([]interface{})
	if !ok || !ok2 || len(keys) != len(offs) || len(keys) > 65535 {
		return nil, fmt.Errorf("expected one offset pair per field")
	}
	s := rec[3].(string)
	var items []rawEnvField
	if body != nil {
		items = make([]rawEnvField, len(keys))
	}
	total := 0
	for i, k := range keys {
		key, ok := k.(string)
		pair, valid := offs[i].([]interface{})
		if !ok || len(key) > 65535 || !utf8.ValidString(key) || !valid || len(pair) != 2 {
			return nil, fmt.Errorf("invalid field %d", i)
		}
		start, a := offset(pair[0], len(s))
		size, b := offset(pair[1], len(s)-start)
		end := start + size
		if !a || !b || (start < len(s) && !utf8.RuneStart(s[start])) || (end < len(s) && !utf8.RuneStart(s[end])) || size > maxValueSize-total {
			return nil, fmt.Errorf("invalid byte range for field %d", i)
		}
		total += size
		if body != nil {
			items[i] = rawEnvField{key: key, blob: body[start:end]}
		}
	}
	return items, nil
}
