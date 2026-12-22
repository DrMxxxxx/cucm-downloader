package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	yamlIntTag   = "!!int"
	yamlNullTag  = "!!null"
	yamlMergeTag = "!!merge"

	emptyFileMessage = "the file holds no configuration"
)

var (
	durationType    = reflect.TypeFor[time.Duration]()
	yamlLinePattern = regexp.MustCompile(`line (\d+)`)
)

// decode parses the file content into the raw model.
//
// The library's own errors name a line instead of a field, and they repeat the offending value,
// which could be a misplaced secret. It also truncates 7.5 to 7 for an integer field. checkShape
// therefore inspects the tree first and reports by field path, and the KnownFields decode stays
// as the strict final authority.
func decode(data []byte) (fileConfig, error) {
	root, err := parseSingleDocument(data)
	if err != nil {
		return fileConfig{}, err
	}
	if err := checkShape(root, reflect.TypeFor[fileConfig](), ""); err != nil {
		return fileConfig{}, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	var file fileConfig
	if err := decoder.Decode(&file); err != nil {
		return fileConfig{}, yamlError(err)
	}
	return file, nil
}

func parseSingleDocument(data []byte) (*yaml.Node, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New(emptyFileMessage)
		}
		return nil, yamlError(err)
	}
	var second yaml.Node
	switch err := decoder.Decode(&second); {
	case err == nil:
		return nil, errors.New("the file holds more than one YAML document")
	case !errors.Is(err, io.EOF):
		return nil, yamlError(err)
	}
	root := document.Content[0]
	if root.ShortTag() == yamlNullTag {
		return nil, errors.New(emptyFileMessage)
	}
	return root, nil
}

// yamlError keeps only the line number of a library error, because the rest of the text can
// quote file content.
func yamlError(err error) error {
	match := yamlLinePattern.FindStringSubmatch(err.Error())
	if match == nil {
		return errors.New("invalid YAML")
	}
	return fmt.Errorf("invalid YAML near line %s", match[1])
}

// checkShape compares a YAML node with the Go type it will decode into and returns the first
// mismatch by field path.
func checkShape(node *yaml.Node, target reflect.Type, path string) error {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	switch target.Kind() {
	case reflect.Pointer:
		return checkShape(node, target.Elem(), path)
	case reflect.Struct:
		fields := yamlFields(target)
		return checkEntries(node, path, func(key string) (reflect.Type, bool) {
			field, known := fields[key]
			return field, known
		})
	case reflect.Map:
		return checkEntries(node, path, func(string) (reflect.Type, bool) {
			return target.Elem(), true
		})
	case reflect.Slice:
		return checkSequence(node, target.Elem(), path)
	default:
		return checkScalar(node, target, path)
	}
}

// checkEntries checks a mapping. typeOf gives the type a key's value must have, or false for a
// key that does not exist.
func checkEntries(node *yaml.Node, path string, typeOf func(string) (reflect.Type, bool)) error {
	if node.Kind != yaml.MappingNode {
		return fieldError(path, "must be a mapping")
	}
	seen := make(map[string]bool, len(node.Content)/2)
	for index := 0; index+1 < len(node.Content); index += 2 {
		key, value := node.Content[index], node.Content[index+1]
		if key.ShortTag() == yamlMergeTag {
			continue
		}
		field := joinPath(path, key.Value)
		if seen[key.Value] {
			return fieldError(field, "duplicate key")
		}
		seen[key.Value] = true
		target, known := typeOf(key.Value)
		if !known {
			return fieldError(field, "unknown key")
		}
		if err := checkShape(value, target, field); err != nil {
			return err
		}
	}
	return nil
}

func checkSequence(node *yaml.Node, element reflect.Type, path string) error {
	if node.Kind != yaml.SequenceNode {
		return fieldError(path, "must be a list")
	}
	for index, item := range node.Content {
		if err := checkShape(item, element, indexPath(path, index)); err != nil {
			return err
		}
	}
	return nil
}

func checkScalar(node *yaml.Node, target reflect.Type, path string) error {
	if target.Kind() == reflect.Int && node.ShortTag() != yamlIntTag {
		return fieldError(path, "must be a whole number")
	}
	if err := node.Decode(reflect.New(target).Interface()); err != nil {
		return fieldError(path, "must be "+expectedValue(target))
	}
	return nil
}

func expectedValue(target reflect.Type) string {
	switch {
	case target == durationType:
		return "a duration such as 60s"
	case target.Kind() == reflect.Bool:
		return "true or false"
	case target.Kind() == reflect.String:
		return "a text value"
	default:
		return "a number"
	}
}

func yamlFields(target reflect.Type) map[string]reflect.Type {
	fields := make(map[string]reflect.Type, target.NumField())
	for field := range target.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		fields[name] = field.Type
	}
	return fields
}

func fieldError(path, message string) error {
	if path == "" {
		return errors.New("the document " + message)
	}
	return errors.New(path + ": " + message)
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func indexPath(path string, index int) string {
	return fmt.Sprintf("%s[%d]", path, index)
}
