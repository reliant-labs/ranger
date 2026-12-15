package v1alpha1

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

// crdPath is the hand-written CRD the Helm chart installs. The Go types and
// this file are maintained by hand, so this test is the only thing that keeps
// them agreeing: a field added to one and not the other would otherwise be
// silently pruned by the API server (CRD missing it) or never read by the
// operator (types missing it).
const crdPath = "../../../charts/ranger/crds/rangerjobs.ranger.reliantlabs.io.yaml"

const (
	fixCRD = "fix charts/ranger/crds/rangerjobs.ranger.reliantlabs.io.yaml"
	fixGo  = "fix internal/operator/v1alpha1/types.go"
)

type obj = map[string]any

func loadCRD(t *testing.T) obj {
	t.Helper()
	raw, err := os.ReadFile(filepath.FromSlash(crdPath))
	if err != nil {
		t.Fatal(err)
	}
	var doc obj
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse %s: %v", crdPath, err)
	}
	return doc
}

// get walks keys through nested maps; "" when any step is missing.
func get(m obj, keys ...string) any {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(obj)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func str(v any) string { s, _ := v.(string); return s }

func version(t *testing.T, doc obj) obj {
	t.Helper()
	vs, _ := get(doc, "spec", "versions").([]any)
	for _, v := range vs {
		if vm, ok := v.(obj); ok && str(vm["name"]) == Version {
			return vm
		}
	}
	t.Fatalf("the CRD has no version %q; %s", Version, fixCRD)
	return nil
}

func TestCRDIdentity(t *testing.T) {
	doc := loadCRD(t)
	checks := []struct {
		what      string
		got, want string
	}{
		{"apiVersion", str(doc["apiVersion"]), "apiextensions.k8s.io/v1"},
		{"kind", str(doc["kind"]), "CustomResourceDefinition"},
		{"metadata.name", str(get(doc, "metadata", "name")), Resource + "." + Group},
		{"spec.group", str(get(doc, "spec", "group")), Group},
		{"spec.scope", str(get(doc, "spec", "scope")), "Namespaced"},
		{"spec.names.kind", str(get(doc, "spec", "names", "kind")), Kind},
		{"spec.names.plural", str(get(doc, "spec", "names", "plural")), Resource},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("CRD %s = %q, want %q (Go constants Group, Version, Kind, Resource in types.go: change whichever is wrong)", c.what, c.got, c.want)
		}
	}
	v := version(t, doc)
	if v["served"] != true || v["storage"] != true {
		t.Errorf("CRD version %s must be served and the storage version, got served=%v storage=%v; %s", Version, v["served"], v["storage"], fixCRD)
	}
	// Without the status subresource the operator's status writes (a separate
	// /status call, so a spec edit never races a status update) would 404.
	if _, ok := get(v, "subresources", "status").(obj); !ok {
		t.Errorf("CRD version %s must enable the status subresource (subresources.status: {}); the operator writes status through /status; %s", Version, fixCRD)
	}
	if APIVersion != Group+"/"+Version || GroupVersionResource.Group != Group || GroupVersionResource.Version != Version || GroupVersionResource.Resource != Resource {
		t.Errorf("APIVersion/GroupVersionResource disagree with Group/Version/Resource; %s", fixGo)
	}
}

// TestCRDSchemaMatchesGoTypes walks the v1alpha1 openAPIV3Schema and the Go
// types in lockstep.
func TestCRDSchemaMatchesGoTypes(t *testing.T) {
	root, _ := get(version(t, loadCRD(t)), "schema", "openAPIV3Schema").(obj)
	if root == nil {
		t.Fatalf("the CRD has no schema.openAPIV3Schema for %s; %s", Version, fixCRD)
	}
	if req := stringList(root["required"]); !slices.Equal(req, []string{"spec"}) {
		t.Errorf("root schema required = %v, want [spec] (RangerJob.Spec has no omitempty, Status does); %s or %s", req, fixCRD, fixGo)
	}
	props, _ := root["properties"].(obj)
	for _, name := range []string{"spec", "status"} {
		if _, ok := props[name].(obj); !ok {
			t.Fatalf("root schema has no %q property; %s", name, fixCRD)
		}
	}

	w := &walker{t: t, enums: map[string][]string{}}
	w.object("spec", props["spec"].(obj), reflect.TypeFor[RangerJobSpec]())
	w.object("status", props["status"].(obj), reflect.TypeFor[RangerJobStatus]())

	// Every enum must be one the Go constants account for, in both directions.
	want := map[string][]string{
		"spec.hash":             {HashXXH64, HashPrehashed},
		"spec.consistency":      {ConsistencyEventual, ConsistencyLeased},
		"spec.membershipSource": {MembershipHeartbeat, MembershipKubernetes},
		"spec.membershipSourceParams.addressType": {"IPv4", "IPv6"},
		"spec.deletionPolicy":                     {string(DeletionDelete), string(DeletionRetain)},
		"spec.credentials[].role":                 {RoleDataplane, RoleRouting, RoleProxy},
		"status.conditions[].status":              {string(metav1.ConditionTrue), string(metav1.ConditionFalse), string(metav1.ConditionUnknown)},
	}
	for path, wantSet := range want {
		got, ok := w.enums[path]
		if !ok {
			t.Errorf("%s has no enum in the CRD; it should allow exactly %v; %s", path, wantSet, fixCRD)
			continue
		}
		if !sameSet(got, wantSet) {
			t.Errorf("%s enum in the CRD is %v but the Go constants say %v; %s or %s", path, sorted(got), sorted(wantSet), fixCRD, fixGo)
		}
	}
	for path, got := range w.enums {
		if _, ok := want[path]; !ok {
			t.Errorf("%s has an enum %v in the CRD that this test (and types.go) do not account for: add a Go constant set and list it in crd_test.go, or drop the enum from the CRD", path, sorted(got))
		}
	}
}

type walker struct {
	t     *testing.T
	enums map[string][]string
}

type goField struct {
	name      string // Go field name
	json      string
	omitempty bool
	typ       reflect.Type
}

func fieldsOf(t reflect.Type) []goField {
	var out []goField
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" || !f.IsExported() {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		out = append(out, goField{name: f.Name, json: name, omitempty: strings.Contains(opts, "omitempty"), typ: f.Type})
	}
	return out
}

func (w *walker) errorf(format string, args ...any) { w.t.Helper(); w.t.Errorf(format, args...) }

// object compares an object schema with a Go struct: the same property names,
// the same required set, and each property's type.
func (w *walker) object(path string, schema obj, typ reflect.Type) {
	w.t.Helper()
	if got := str(schema["type"]); got != "object" {
		w.errorf("%s: schema type is %q but Go type %s is a struct (object); %s or %s", path, got, typ, fixCRD, fixGo)
		return
	}
	if schema["x-kubernetes-preserve-unknown-fields"] == true {
		w.errorf("%s: schema has x-kubernetes-preserve-unknown-fields but Go type %s is a struct with fixed fields (the API server would keep fields the operator never reads); %s", path, typ, fixCRD)
	}
	props, _ := schema["properties"].(obj)
	fields := fieldsOf(typ)
	goNames := map[string]bool{}
	var wantRequired []string
	for _, f := range fields {
		goNames[f.json] = true
		if !f.omitempty {
			wantRequired = append(wantRequired, f.json)
		}
		prop, ok := props[f.json].(obj)
		if !ok {
			w.errorf("%s.%s: Go field %s.%s has no property in the CRD schema (the API server would prune it from every object); %s or remove the Go field", path, f.json, typ.Name(), f.name, fixCRD)
			continue
		}
		w.property(path+"."+f.json, prop, f.typ, fmt.Sprintf("%s.%s", typ.Name(), f.name))
	}
	for name := range props {
		if !goNames[name] {
			w.errorf("%s.%s: the CRD schema has a property %q with no field in Go type %s (the operator would never read or write it); add a field to %s or remove it from the CRD", path, name, name, typ.Name(), "types.go")
		}
	}
	if got := stringList(schema["required"]); !sameSet(got, wantRequired) {
		w.errorf("%s: schema required = %v, but the Go fields of %s without omitempty are %v; %s or %s", path, sorted(got), typ.Name(), sorted(wantRequired), fixCRD, fixGo)
	}
}

// property compares one property's schema with its Go type.
func (w *walker) property(path string, schema obj, typ reflect.Type, goName string) {
	w.t.Helper()
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if e, ok := schema["enum"].([]any); ok {
		var vals []string
		for _, v := range e {
			vals = append(vals, fmt.Sprint(v))
		}
		w.enums[path] = vals
	}
	typeIs := func(want, format string) {
		w.t.Helper()
		if got := str(schema["type"]); got != want {
			w.errorf("%s: schema type is %q but Go field %s is %s (want %q); %s or %s", path, got, goName, typ, want, fixCRD, fixGo)
		}
		if got := str(schema["format"]); got != format {
			w.errorf("%s: schema format is %q but Go field %s is %s (want %q); %s or %s", path, got, goName, typ, format, fixCRD, fixGo)
		}
	}
	switch {
	case typ == reflect.TypeFor[metav1.Time]():
		typeIs("string", "date-time")
	case typ.Kind() == reflect.String:
		typeIs("string", "")
	case typ.Kind() == reflect.Bool:
		typeIs("boolean", "")
	case typ.Kind() == reflect.Int32:
		typeIs("integer", "int32")
	case typ.Kind() == reflect.Int64:
		typeIs("integer", "int64")
	case typ.Kind() == reflect.Float64:
		typeIs("number", "")
	case typ.Kind() == reflect.Map && typ.Key().Kind() == reflect.String && typ.Elem().Kind() == reflect.Interface:
		typeIs("object", "")
		if schema["x-kubernetes-preserve-unknown-fields"] != true {
			w.errorf("%s: Go field %s is a free-form map, so the schema needs x-kubernetes-preserve-unknown-fields: true (else the API server prunes its contents); %s", path, goName, fixCRD)
		}
	case typ.Kind() == reflect.Slice:
		typeIs("array", "")
		items, ok := schema["items"].(obj)
		if !ok {
			w.errorf("%s: array schema has no items; %s", path, fixCRD)
			return
		}
		elem := typ.Elem()
		if elem.Kind() == reflect.Struct && elem != reflect.TypeFor[metav1.Time]() {
			w.object(path+"[]", items, elem)
		} else {
			w.property(path+"[]", items, elem, goName+" element")
		}
	case typ.Kind() == reflect.Struct:
		w.object(path, schema, typ)
	default:
		w.errorf("%s: Go field %s has type %s, which crd_test.go does not know how to compare with a schema; teach it here or use a supported type", path, goName, typ)
	}
}

func stringList(v any) []string {
	var out []string
	l, _ := v.([]any)
	for _, e := range l {
		out = append(out, fmt.Sprint(e))
	}
	return out
}

func sorted(s []string) []string {
	c := slices.Clone(s)
	sort.Strings(c)
	return c
}

func sameSet(a, b []string) bool { return slices.Equal(sorted(a), sorted(b)) }
