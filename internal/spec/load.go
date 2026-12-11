package spec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/ast"
	"github.com/goccy/go-yaml/parser"

	"github.com/crucible-verify/crucible/internal/errs"
)

// Source records the origin of a loaded document.
type Source struct {
	// Path is the file path as given by the user (may be relative).
	Path string
	// Digest is "sha256:<hex>" of the raw bytes.
	Digest string
	Bytes  []byte

	file *ast.File
}

// Locate maps a YAML path such as "$.spec.faults[0].action.type" to a
// 1-based line and column. It returns zeros when the path cannot be resolved
// (for example a field that is absent because it was defaulted); callers
// then fall back to the nearest existing parent.
func (s *Source) Locate(path string) (line, col int) {
	if s == nil || s.file == nil {
		return 0, 0
	}
	for p := path; p != "" && p != "$"; p = parentPath(p) {
		yp, err := yaml.PathString(p)
		if err != nil {
			continue
		}
		node, err := yp.FilterFile(s.file)
		if err != nil || node == nil {
			continue
		}
		tok := node.GetToken()
		if tok == nil || tok.Position == nil {
			continue
		}
		return tok.Position.Line, tok.Position.Column
	}
	return 0, 0
}

func parentPath(p string) string {
	if strings.HasSuffix(p, "]") {
		if i := strings.LastIndexByte(p, '['); i > 0 {
			return p[:i]
		}
	}
	if i := strings.LastIndexByte(p, '.'); i > 0 {
		return p[:i]
	}
	return ""
}

// DigestBytes returns "sha256:<hex>" of b.
func DigestBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

type header struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
}

// DetectKind returns the document kind after checking apiVersion.
func DetectKind(path string, data []byte) (string, error) {
	var h header
	if err := yaml.Unmarshal(data, &h); err != nil {
		return "", decodeDiagnostics(path, err).Err()
	}
	if h.APIVersion != APIVersion {
		return "", Diagnostics{{File: path, Line: 1, Col: 1, Path: "$.apiVersion", Level: LevelError,
			Msg:  fmt.Sprintf("apiVersion %q is not supported", h.APIVersion),
			Hint: "set apiVersion: " + APIVersion}}.Err()
	}
	switch h.Kind {
	case KindScenario, KindEnvironment, KindProject:
		return h.Kind, nil
	default:
		return "", Diagnostics{{File: path, Line: 1, Col: 1, Path: "$.kind", Level: LevelError,
			Msg:  fmt.Sprintf("kind %q is not one of Scenario, Environment, Project", h.Kind),
			Hint: "set kind to Scenario, Environment or Project"}}.Err()
	}
}

// ReadFile reads a document from disk.
func ReadFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "spec.read", err, "cannot read file")
	}
	return data, nil
}

// LoadScenarioFile reads, decodes, defaults and structurally validates a
// scenario. project may be nil.
func LoadScenarioFile(path string, project *Project) (*Scenario, error) {
	data, err := ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseScenario(path, data, project)
}

// ParseScenario is LoadScenarioFile for in-memory bytes.
func ParseScenario(path string, data []byte, project *Project) (*Scenario, error) {
	var s Scenario
	src, err := decodeStrict(path, data, KindScenario, &s)
	if err != nil {
		return nil, err
	}
	s.Source = src
	s.ApplyDefaults(project)
	if d := s.Validate(); d.HasErrors() {
		return nil, d.Err()
	}
	return &s, nil
}

// LoadEnvironmentFile reads, decodes, defaults and validates an environment.
func LoadEnvironmentFile(path string) (*Environment, error) {
	data, err := ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseEnvironment(path, data)
}

// ParseEnvironment is LoadEnvironmentFile for in-memory bytes.
func ParseEnvironment(path string, data []byte) (*Environment, error) {
	var e Environment
	src, err := decodeStrict(path, data, KindEnvironment, &e)
	if err != nil {
		return nil, err
	}
	e.Source = src
	e.ApplyDefaults()
	if d := e.Validate(); d.HasErrors() {
		return nil, d.Err()
	}
	return &e, nil
}

// LoadProjectFile reads, decodes, defaults and validates a project file.
func LoadProjectFile(path string) (*Project, error) {
	data, err := ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseProject(path, data)
}

// ParseProject is LoadProjectFile for in-memory bytes.
func ParseProject(path string, data []byte) (*Project, error) {
	var p Project
	src, err := decodeStrict(path, data, KindProject, &p)
	if err != nil {
		return nil, err
	}
	p.Source = src
	p.ApplyDefaults()
	if d := p.Validate(); d.HasErrors() {
		return nil, d.Err()
	}
	return &p, nil
}

func decodeStrict(path string, data []byte, wantKind string, out any) (*Source, error) {
	kind, err := DetectKind(path, data)
	if err != nil {
		return nil, err
	}
	if kind != wantKind {
		return nil, Diagnostics{{File: path, Line: 1, Col: 1, Path: "$.kind", Level: LevelError,
			Msg: fmt.Sprintf("expected a %s document, found %s", wantKind, kind)}}.Err()
	}
	if n := countDocuments(data); n > 1 {
		return nil, Diagnostics{{File: path, Line: 1, Col: 1, Path: "$", Level: LevelError,
			Msg: fmt.Sprintf("file contains %d YAML documents; one document per file is supported", n)}}.Err()
	}
	if err := yaml.UnmarshalWithOptions(data, out, yaml.Strict()); err != nil {
		return nil, decodeDiagnostics(path, err).Err()
	}
	file, err := parser.ParseBytes(data, 0)
	if err != nil {
		return nil, decodeDiagnostics(path, err).Err()
	}
	return &Source{Path: path, Digest: DigestBytes(data), Bytes: data, file: file}, nil
}

func countDocuments(data []byte) int {
	n := 1
	for _, line := range bytes.Split(data, []byte("\n")) {
		if bytes.Equal(bytes.TrimRight(line, " \t\r"), []byte("---")) {
			n++
		}
	}
	// A leading "---" starts the first document rather than a second one.
	if bytes.HasPrefix(bytes.TrimLeft(data, " \t\r\n"), []byte("---")) {
		n--
	}
	return n
}

var posPrefix = regexp.MustCompile(`^\[(\d+):(\d+)\]\s*`)

// decodeDiagnostics converts a go-yaml error (which embeds a "[line:col]"
// prefix and a source excerpt) into a positioned diagnostic.
func decodeDiagnostics(path string, err error) Diagnostics {
	msg := err.Error()
	d := Diagnostic{File: path, Level: LevelError, Msg: msg}
	if m := posPrefix.FindStringSubmatch(msg); m != nil {
		d.Line, _ = strconv.Atoi(m[1])
		d.Col, _ = strconv.Atoi(m[2])
		d.Msg = strings.TrimSpace(msg[len(m[0]):])
	}
	return Diagnostics{d}
}

// Document is one raw specification document carried in a Bundle.
type Document struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Path   string `json:"path"`
	Digest string `json:"digest"`
	Bytes  []byte `json:"bytes"`
}

// Bundle is the self-contained set of documents a run executes. It is
// archived with every run and shipped to distributed workers. Secret
// references stay unresolved inside a bundle; each worker resolves them
// locally, so secrets never transit the coordinator.
type Bundle struct {
	Project     *Document  `json:"project,omitempty"`
	Environment Document   `json:"environment"`
	Scenarios   []Document `json:"scenarios"`
}

// NewBundle builds a bundle from loaded documents.
func NewBundle(env *Environment, scenarios []*Scenario, project *Project) (*Bundle, error) {
	b := &Bundle{}
	if env == nil || env.Source == nil {
		return nil, errs.New(errs.KindInternal, "spec.bundle", "environment has no source")
	}
	b.Environment = Document{Kind: KindEnvironment, Name: env.Metadata.Name, Path: env.Source.Path, Digest: env.Source.Digest, Bytes: env.Source.Bytes}
	if project != nil && project.Source != nil {
		b.Project = &Document{Kind: KindProject, Name: project.Metadata.Name, Path: project.Source.Path, Digest: project.Source.Digest, Bytes: project.Source.Bytes}
	}
	seen := map[string]string{}
	for _, s := range scenarios {
		if s.Source == nil {
			return nil, errs.New(errs.KindInternal, "spec.bundle", "scenario has no source")
		}
		if prev, dup := seen[s.Metadata.Name]; dup {
			return nil, errs.Newf(errs.KindInvalidSpec, "spec.bundle", "scenario name %q is declared by both %s and %s", s.Metadata.Name, prev, s.Source.Path)
		}
		seen[s.Metadata.Name] = s.Source.Path
		b.Scenarios = append(b.Scenarios, Document{Kind: KindScenario, Name: s.Metadata.Name, Path: s.Source.Path, Digest: s.Source.Digest, Bytes: s.Source.Bytes})
	}
	sort.Slice(b.Scenarios, func(i, j int) bool { return b.Scenarios[i].Name < b.Scenarios[j].Name })
	return b, nil
}

// Digest identifies the bundle by the digests of its documents.
func (b *Bundle) Digest() string {
	var parts []string
	if b.Project != nil {
		parts = append(parts, "project="+b.Project.Digest)
	}
	parts = append(parts, "environment="+b.Environment.Digest)
	for _, s := range b.Scenarios {
		parts = append(parts, "scenario:"+s.Name+"="+s.Digest)
	}
	return DigestBytes([]byte(strings.Join(parts, "\n")))
}

// Load parses every document in the bundle.
func (b *Bundle) Load() (*Environment, []*Scenario, *Project, error) {
	var project *Project
	if b.Project != nil {
		p, err := ParseProject(b.Project.Path, b.Project.Bytes)
		if err != nil {
			return nil, nil, nil, err
		}
		project = p
	}
	env, err := ParseEnvironment(b.Environment.Path, b.Environment.Bytes)
	if err != nil {
		return nil, nil, nil, err
	}
	scenarios := make([]*Scenario, 0, len(b.Scenarios))
	for _, d := range b.Scenarios {
		s, err := ParseScenario(d.Path, d.Bytes, project)
		if err != nil {
			return nil, nil, nil, err
		}
		scenarios = append(scenarios, s)
	}
	return env, scenarios, project, nil
}

// Scenario returns the named scenario document.
func (b *Bundle) Scenario(name string) (Document, bool) {
	for _, d := range b.Scenarios {
		if d.Name == name {
			return d, true
		}
	}
	return Document{}, false
}
