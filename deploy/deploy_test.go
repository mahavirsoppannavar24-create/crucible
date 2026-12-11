package deploy

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"

	"github.com/crucible-verify/crucible/internal/runner"
)

// The subcommands, environment variables and ports the binary exposes
// (internal/cli and internal/config). The manifests must use only these.
var (
	subcommands = []string{
		"run", "replay", "compare", "validate", "explain", "schema",
		"coordinator", "worker", "migrate", "journal", "runs", "version",
	}
	crucibleEnv = []string{
		"CRUCIBLE_PROJECT", "CRUCIBLE_RUN_DIR", "CRUCIBLE_COORDINATOR_URL",
		"CRUCIBLE_COORDINATOR_TOKEN", "CRUCIBLE_COORDINATOR_TOKEN_FILE",
		"CRUCIBLE_WORKER_TOKEN", "CRUCIBLE_WORKER_TOKEN_FILE",
		"CRUCIBLE_DATABASE_URL", "CRUCIBLE_DATABASE_URL_FILE",
		"CRUCIBLE_LISTEN_ADDR", "CRUCIBLE_LOG_LEVEL", "CRUCIBLE_LOG_FORMAT",
		"CRUCIBLE_TLS_CERT_FILE", "CRUCIBLE_TLS_KEY_FILE", "CRUCIBLE_TLS_CA_FILE", "CRUCIBLE_INSECURE_H2C",
		"CRUCIBLE_WORKER_POLICY_FILE", "CRUCIBLE_WORKER_UNRESTRICTED",
	}
	secretEnv = []string{
		"CRUCIBLE_DATABASE_URL", "CRUCIBLE_COORDINATOR_TOKEN", "CRUCIBLE_WORKER_TOKEN",
		"POSTGRES_PASSWORD", "CRUCIBLE_DB_OWNER_PASSWORD", "CRUCIBLE_DB_APP_PASSWORD",
	}
	// composeEnv is, per compose service, exactly the variables it receives.
	// Workers run untrusted agent code and environment files submitted by
	// clients, so they get the coordinator URL and their own token and
	// nothing else; the coordinator gets no schema-owner credentials.
	composeEnv = map[string][]string{
		"postgres":    {"POSTGRES_PASSWORD", "CRUCIBLE_DB_OWNER_PASSWORD", "CRUCIBLE_DB_APP_PASSWORD"},
		"migrate":     {"CRUCIBLE_DATABASE_URL"},
		"coordinator": {"CRUCIBLE_LISTEN_ADDR", "CRUCIBLE_DATABASE_URL", "CRUCIBLE_COORDINATOR_TOKEN", "CRUCIBLE_WORKER_TOKEN", "CRUCIBLE_INSECURE_H2C", "CRUCIBLE_LOG_FORMAT"},
		"worker":      {"CRUCIBLE_COORDINATOR_URL", "CRUCIBLE_WORKER_TOKEN", "CRUCIBLE_INSECURE_H2C", "CRUCIBLE_WORKER_POLICY_FILE", "CRUCIBLE_LOG_FORMAT"},
	}
)

const coordinatorPort = 18200

type doc = map[string]any

// readDocs decodes every document of a (possibly multi-document) YAML file.
func readDocs(t *testing.T, path string) []doc {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var out []doc
	for {
		var d doc
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if d != nil {
			out = append(out, d)
		}
	}
}

func yamlFiles(t *testing.T) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && (strings.HasSuffix(p, ".yaml") || strings.HasSuffix(p, ".yml")) {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func get(v any, path ...string) any {
	for _, k := range path {
		m, ok := v.(doc)
		if !ok {
			return nil
		}
		v = m[k]
	}
	return v
}

func list(v any) []any {
	l, _ := v.([]any)
	return l
}

func strs(v any) []string {
	var out []string
	for _, e := range list(v) {
		s, _ := e.(string)
		out = append(out, s)
	}
	return out
}

func str(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case uint64:
		return "n"
	}
	return ""
}

// checkCommand verifies that args start with a documented subcommand and that
// the subcommands with arguments of their own use them as documented.
func checkCommand(t *testing.T, where string, args []string) {
	t.Helper()
	if len(args) == 0 {
		t.Errorf("%s: empty command", where)
		return
	}
	if !slices.Contains(subcommands, args[0]) {
		t.Errorf("%s: %q is not a crucible subcommand", where, args[0])
		return
	}
	switch args[0] {
	case "migrate":
		if len(args) != 2 || (args[1] != "up" && args[1] != "status") {
			t.Errorf("%s: migrate takes up or status, got %v", where, args[1:])
		}
	case "worker":
		for i := 1; i < len(args); i++ {
			if args[i] != "--capacity" || i+1 >= len(args) || !regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(args[i+1]) {
				t.Errorf("%s: worker accepts --capacity N, got %v", where, args[1:])
				break
			}
			i++
		}
	case "coordinator":
		if len(args) != 1 {
			t.Errorf("%s: coordinator takes no arguments here, got %v", where, args[1:])
		}
	}
}

func TestEveryYAMLFileParses(t *testing.T) {
	files := yamlFiles(t)
	if len(files) < 5 {
		t.Fatalf("found only %v", files)
	}
	for _, f := range files {
		if len(readDocs(t, f)) == 0 {
			t.Errorf("%s has no documents", f)
		}
	}
}

func TestDockerfile(t *testing.T) {
	raw, err := os.ReadFile("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"FROM golang:1.27 AS build",
		"CGO_ENABLED=0",
		"-trimpath",
		"./cmd/crucible",
		"internal/buildinfo.Version",
		"FROM gcr.io/distroless/static-debian12:nonroot AS crucible",
		`ENTRYPOINT ["/usr/local/bin/crucible"]`,
		"EXPOSE 18200",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("Dockerfile lacks %q", want)
		}
	}
	// The last stage is the default build target and must be the crucible image.
	froms := regexp.MustCompile(`(?m)^FROM .* AS (\w+)$`).FindAllStringSubmatch(text, -1)
	if len(froms) != 3 || froms[len(froms)-1][1] != "crucible" {
		t.Errorf("stages = %v, want the crucible stage last", froms)
	}
	if strings.Contains(text, "USER root") || strings.Contains(text, "latest") {
		t.Error("Dockerfile must not switch to root or use a floating tag")
	}
	final := text[strings.LastIndex(text, "FROM gcr.io"):]
	if !strings.Contains(final, "COPY --from=build /out/crucible /usr/local/bin/crucible") {
		t.Error("the final stage does not copy the built binary")
	}
	// The module's go.mod must name the Go toolchain family the builder image uses.
	mod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if m := regexp.MustCompile(`(?m)^go (\d+\.\d+)`).FindSubmatch(mod); m == nil || string(m[1]) != "1.27" {
		t.Errorf("go.mod go directive does not match golang:1.27: %s", m)
	}
	if !strings.Contains(string(mod), "module github.com/crucible-verify/crucible") ||
		!strings.Contains(text, "github.com/crucible-verify/crucible/internal/buildinfo.Version") {
		t.Error("the version ldflag does not name a package of this module")
	}
}

func TestComposeFile(t *testing.T) {
	d := readDocs(t, "docker-compose.yml")[0]
	services, _ := get(d, "services").(doc)
	var names []string
	for name := range services {
		names = append(names, name)
	}
	slices.Sort(names)
	if want := []string{"coordinator", "migrate", "postgres", "worker"}; !slices.Equal(names, want) {
		t.Errorf("services = %v, want %v", names, want)
	}
	for name, s := range services {
		if get(s, "privileged") == true {
			t.Errorf("%s is privileged", name)
		}
		// env_file would hand every service every value in .env.
		if get(s, "env_file") != nil {
			t.Errorf("%s reads env_file; pass each service only the variables it uses", name)
		}
		env := envMap(get(s, "environment"))
		var keys []string
		for key, v := range env {
			keys = append(keys, key)
			if slices.Contains(secretEnv, key) && !strings.Contains(v, "${") {
				t.Errorf("%s sets %s to a literal value; secrets come from .env", name, key)
			}
		}
		slices.Sort(keys)
		want := slices.Sorted(slices.Values(composeEnv[name]))
		if !slices.Equal(keys, want) {
			t.Errorf("%s environment = %v, want exactly %v", name, keys, want)
		}
	}
	for _, name := range []string{"migrate", "coordinator", "worker"} {
		cmd := strs(get(services[name], "command"))
		checkCommand(t, "compose "+name, cmd)
		if get(services[name], "read_only") != true {
			t.Errorf("%s does not use a read-only root filesystem", name)
		}
	}
	if got := strs(get(services["migrate"], "command")); !slices.Equal(got, []string{"migrate", "up"}) {
		t.Errorf("migrate command = %v", got)
	}
	if got := get(services["migrate"], "restart"); got != "no" {
		t.Errorf("migrate restart = %v, want a one-shot", got)
	}
	if get(services["coordinator"], "depends_on", "migrate", "condition") != "service_completed_successfully" {
		t.Error("the coordinator must wait for the migration to complete")
	}
	if get(services["migrate"], "depends_on", "postgres", "condition") != "service_healthy" {
		t.Error("the migration must wait for the database to be healthy")
	}
	if !slices.Contains(strs(get(services["coordinator"], "ports")), "127.0.0.1:18200:18200") {
		t.Errorf("coordinator ports = %v", get(services["coordinator"], "ports"))
	}
	coordinator := envMap(get(services["coordinator"], "environment"))
	if coordinator["CRUCIBLE_LISTEN_ADDR"] != "0.0.0.0:18200" {
		t.Errorf("coordinator listen address = %q", coordinator["CRUCIBLE_LISTEN_ADDR"])
	}
	worker := envMap(get(services["worker"], "environment"))
	if worker["CRUCIBLE_COORDINATOR_URL"] != "http://coordinator:18200" {
		t.Errorf("worker coordinator URL = %q", worker["CRUCIBLE_COORDINATOR_URL"])
	}
	// The coordinator binds a non-loopback address with tokens and no TLS,
	// which it refuses without the plaintext acknowledgement; workers do
	// not send their token over plaintext h2c without it either.
	if coordinator["CRUCIBLE_INSECURE_H2C"] != "true" || worker["CRUCIBLE_INSECURE_H2C"] != "true" {
		t.Error("compose serves h2c on the bridge network; coordinator and workers must acknowledge it with CRUCIBLE_INSECURE_H2C")
	}
	// Workers refuse to start without a policy decision; the policy file
	// they name must be mounted and must be a valid policy.
	checkWorkerPolicyMount(t, worker["CRUCIBLE_WORKER_POLICY_FILE"], strs(get(services["worker"], "volumes")))
	if n := get(services["worker"], "deploy", "replicas"); n != uint64(2) {
		t.Errorf("worker replicas = %v, want 2", n)
	}

	// The migration connects as the schema owner and the coordinator as the
	// row-level role, both as created by initdb.
	roles := initdbVars(t)
	migrateURL := envMap(get(services["migrate"], "environment"))["CRUCIBLE_DATABASE_URL"]
	for _, c := range []struct{ who, url, role string }{
		{"migrate", migrateURL, roles["owner_role"]},
		{"coordinator", coordinator["CRUCIBLE_DATABASE_URL"], roles["app_role"]},
	} {
		if want := "postgres://" + c.role + ":"; !strings.HasPrefix(c.url, want) || !strings.Contains(c.url, "@postgres:5432/"+roles["database"]+"?") {
			t.Errorf("%s CRUCIBLE_DATABASE_URL = %q, want role %s on database %s", c.who, c.url, c.role, roles["database"])
		}
	}
	// Until initialisation finishes, the image's temporary server listens
	// on its Unix socket only; a socket health check would report healthy
	// before the roles exist.
	if hc := strings.Join(strs(get(services["postgres"], "healthcheck", "test")), " "); !strings.Contains(hc, "-h 127.0.0.1") {
		t.Errorf("postgres health check %q must connect over TCP", hc)
	}
	pg := envMap(get(services["postgres"], "environment"))
	if _, set := pg["POSTGRES_USER"]; set {
		t.Error("POSTGRES_USER is the superuser; keep the image default and use the initdb roles")
	}
}

// initdbVars returns the psql variables 10-crucible-roles.sh passes to
// crucible-roles.psql, after checking how the postgres image will run them.
func initdbVars(t *testing.T) map[string]string {
	t.Helper()
	entries, err := os.ReadDir("initdb")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		// The image runs *.sh, *.sql and compressed *.sql files in name
		// order and ignores everything else.
		if ext := filepath.Ext(e.Name()); ext != ".sh" && ext != ".psql" {
			t.Errorf("initdb/%s: only the .sh driver and the .psql it runs belong here", e.Name())
		}
	}
	info, err := os.Stat(filepath.Join("initdb", "10-crucible-roles.sh"))
	if err != nil {
		t.Fatal(err)
	}
	// Executable, so the image runs it in a shell of its own instead of
	// sourcing it into the entrypoint.
	if info.Mode().Perm()&0o111 == 0 {
		t.Error("initdb/10-crucible-roles.sh is not executable")
	}
	raw, err := os.ReadFile(filepath.Join("initdb", "10-crucible-roles.sh"))
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	if !strings.Contains(script, "-f /docker-entrypoint-initdb.d/crucible-roles.psql") {
		t.Error("10-crucible-roles.sh does not run crucible-roles.psql")
	}
	vars := map[string]string{}
	for _, m := range regexp.MustCompile(`-v "?(\w+)=([^"\s]+)"?`).FindAllStringSubmatch(script, -1) {
		vars[m[1]] = m[2]
	}
	for _, need := range []string{"database", "owner_role", "app_role", "owner_password", "app_password"} {
		if vars[need] == "" {
			t.Errorf("10-crucible-roles.sh does not set psql variable %s", need)
		}
	}
	// The passwords come from the postgres service's environment.
	compose := readDocs(t, "docker-compose.yml")[0]
	pg := envMap(get(compose, "services", "postgres", "environment"))
	for _, v := range []string{vars["owner_password"], vars["app_password"]} {
		name := strings.TrimPrefix(v, "$")
		if _, ok := pg[name]; !ok || !strings.HasPrefix(v, "$") {
			t.Errorf("init password %q is not taken from the postgres service environment", v)
		}
	}
	return vars
}

func envMap(v any) map[string]string {
	out := map[string]string{}
	switch e := v.(type) {
	case doc:
		for k, val := range e {
			out[k] = toString(val)
		}
	case []any:
		for _, item := range e {
			k, val, _ := strings.Cut(toString(item), "=")
			out[k] = val
		}
	}
	return out
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func TestComposeEnvExampleHasOnlyPlaceholders(t *testing.T) {
	raw, err := os.ReadFile(".env.example")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || !strings.HasPrefix(v, "change-me") {
			t.Errorf("line %q is not a placeholder assignment", line)
		}
		seen[k] = v
	}
	for _, need := range []string{"POSTGRES_PASSWORD", "CRUCIBLE_DB_OWNER_PASSWORD", "CRUCIBLE_DB_APP_PASSWORD", "CRUCIBLE_COORDINATOR_TOKEN", "CRUCIBLE_WORKER_TOKEN"} {
		if seen[need] == "" {
			t.Errorf(".env.example lacks %s", need)
		}
	}
	// Every ${VAR} interpolated by the compose file is provided by .env.
	compose, _ := os.ReadFile("docker-compose.yml")
	for _, m := range regexp.MustCompile(`\$\{([A-Z_]+)`).FindAllStringSubmatch(string(compose), -1) {
		if seen[m[1]] == "" {
			t.Errorf("docker-compose.yml interpolates ${%s}, which .env.example does not define", m[1])
		}
	}
}

func TestKubernetesManifests(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("k8s", "*.yaml"))
	byKind := map[string][]doc{}
	for _, f := range files {
		for _, d := range readDocs(t, f) {
			kind := str(d["kind"])
			byKind[kind] = append(byKind[kind], d)
			if kind == "Secret" {
				t.Errorf("%s: Secrets are created by the operator, not committed", f)
			}
		}
	}
	for _, kind := range []string{"Namespace", "Deployment", "Service", "Job", "Kustomization"} {
		if len(byKind[kind]) == 0 {
			t.Errorf("no %s manifest", kind)
		}
	}
	if n := len(byKind["Deployment"]); n != 2 {
		t.Fatalf("deployments = %d, want coordinator and worker", n)
	}

	workloads := slices.Concat(byKind["Deployment"], byKind["Job"])
	for _, w := range workloads {
		name := str(get(w, "metadata", "name"))
		if get(w, "metadata", "namespace") != "crucible" {
			t.Errorf("%s is not in the crucible namespace", name)
		}
		podSpec := get(w, "spec", "template", "spec")
		sc := get(podSpec, "securityContext")
		if get(sc, "runAsNonRoot") != true {
			t.Errorf("%s: pod does not set runAsNonRoot", name)
		}
		if get(sc, "seccompProfile", "type") != "RuntimeDefault" {
			t.Errorf("%s: pod does not use the RuntimeDefault seccomp profile", name)
		}
		containers := list(get(podSpec, "containers"))
		if len(containers) != 1 {
			t.Fatalf("%s: containers = %d", name, len(containers))
		}
		c := containers[0]
		image := str(get(c, "image"))
		if !regexp.MustCompile(`^crucible:\d+\.\d+\.\d+$`).MatchString(image) {
			t.Errorf("%s: image %q is not a pinned crucible image", name, image)
		}
		checkCommand(t, name, strs(get(c, "args")))
		if get(c, "securityContext", "readOnlyRootFilesystem") != true ||
			get(c, "securityContext", "allowPrivilegeEscalation") != false ||
			!slices.Equal(strs(get(c, "securityContext", "capabilities", "drop")), []string{"ALL"}) {
			t.Errorf("%s: container security context is not locked down: %v", name, get(c, "securityContext"))
		}
		if get(c, "resources", "requests", "cpu") == nil || get(c, "resources", "requests", "memory") == nil {
			t.Errorf("%s: resource requests are missing", name)
		}
		for _, e := range list(get(c, "env")) {
			key := str(get(e, "name"))
			if !slices.Contains(crucibleEnv, key) {
				t.Errorf("%s: env var %s is not documented", name, key)
			}
			if slices.Contains(secretEnv, key) {
				if get(e, "value") != nil || get(e, "valueFrom", "secretKeyRef", "name") != "crucible-secrets" {
					t.Errorf("%s: %s must come from the crucible-secrets Secret", name, key)
				}
			}
		}
	}

	coordinator := byKind["Deployment"][0]
	if !strings.HasSuffix(str(get(coordinator, "metadata", "name")), "coordinator") {
		coordinator = byKind["Deployment"][1]
	}
	c := list(get(coordinator, "spec", "template", "spec", "containers"))[0]
	if p := get(list(get(c, "ports"))[0], "containerPort"); p != uint64(coordinatorPort) {
		t.Errorf("coordinator port = %v", p)
	}
	if get(c, "readinessProbe", "httpGet", "path") != "/readyz" || get(c, "livenessProbe", "httpGet", "path") != "/healthz" {
		t.Error("coordinator probes must use /readyz for readiness and /healthz for liveness")
	}
	// The coordinator binds a non-loopback address with tokens, so it must
	// serve TLS (it refuses plaintext there), and its probes must speak it.
	cenv := map[string]string{}
	for _, e := range list(get(c, "env")) {
		cenv[str(get(e, "name"))] = str(get(e, "value"))
	}
	if cenv["CRUCIBLE_TLS_CERT_FILE"] == "" || cenv["CRUCIBLE_TLS_KEY_FILE"] == "" || cenv["CRUCIBLE_INSECURE_H2C"] != "" {
		t.Errorf("coordinator must serve TLS: env %v", cenv)
	}
	if get(c, "readinessProbe", "httpGet", "scheme") != "HTTPS" || get(c, "livenessProbe", "httpGet", "scheme") != "HTTPS" {
		t.Error("coordinator probes must use scheme HTTPS")
	}
	if got := slices.Collect(func(yield func(string) bool) {
		for _, e := range list(get(c, "env")) {
			if !yield(str(get(e, "name"))) {
				return
			}
		}
	}); !slices.Contains(got, "CRUCIBLE_COORDINATOR_TOKEN") || !slices.Contains(got, "CRUCIBLE_WORKER_TOKEN") {
		t.Errorf("coordinator env = %v: tokens are required to bind a non-loopback address", got)
	}

	svc := byKind["Service"][0]
	if p := get(list(get(svc, "spec", "ports"))[0], "port"); p != uint64(coordinatorPort) {
		t.Errorf("service port = %v", p)
	}
	workerEnv := map[string]string{}
	for _, d := range byKind["Deployment"] {
		if strings.HasSuffix(str(get(d, "metadata", "name")), "worker") {
			if get(d, "spec", "replicas") != uint64(2) {
				t.Errorf("worker replicas = %v", get(d, "spec", "replicas"))
			}
			wc := list(get(d, "spec", "template", "spec", "containers"))[0]
			for _, e := range list(get(wc, "env")) {
				workerEnv[str(get(e, "name"))] = str(get(e, "value"))
			}
		}
	}
	if want := "https://" + str(get(svc, "metadata", "name")) + ":18200"; workerEnv["CRUCIBLE_COORDINATOR_URL"] != want {
		t.Errorf("worker coordinator URL = %q, want %q", workerEnv["CRUCIBLE_COORDINATOR_URL"], want)
	}
	if workerEnv["CRUCIBLE_TLS_CA_FILE"] == "" {
		t.Error("workers must trust the coordinator's CA (CRUCIBLE_TLS_CA_FILE)")
	}
	if workerEnv["CRUCIBLE_WORKER_POLICY_FILE"] == "" {
		t.Error("workers refuse to start without a policy decision (CRUCIBLE_WORKER_POLICY_FILE)")
	}
	policies := 0
	for _, cm := range byKind["ConfigMap"] {
		if str(get(cm, "metadata", "name")) == "crucible-worker-policy" {
			policies++
			checkPolicy(t, "ConfigMap crucible-worker-policy", []byte(str(get(cm, "data", "worker-policy.yaml"))))
		}
	}
	if policies != 1 {
		t.Errorf("found %d crucible-worker-policy ConfigMaps, want 1", policies)
	}
	if got := get(byKind["Job"][0], "spec", "template", "spec", "restartPolicy"); got != "OnFailure" {
		t.Errorf("migrate job restartPolicy = %v", got)
	}

	// Which Secret keys each workload may read: the schema owner's URL only
	// in the migration Job, the row-level role's URL only in the
	// coordinator, and nothing but the worker token in the workers.
	wantKeys := map[string][]string{
		"crucible-migrate":     {"CRUCIBLE_DATABASE_URL=migrate-database-url"},
		"crucible-coordinator": {"CRUCIBLE_COORDINATOR_TOKEN=coordinator-token", "CRUCIBLE_DATABASE_URL=database-url", "CRUCIBLE_WORKER_TOKEN=worker-token"},
		"crucible-worker":      {"CRUCIBLE_WORKER_TOKEN=worker-token"},
	}
	for _, w := range workloads {
		name := str(get(w, "metadata", "name"))
		var got []string
		for _, e := range list(get(list(get(w, "spec", "template", "spec", "containers"))[0], "env")) {
			if key := str(get(e, "valueFrom", "secretKeyRef", "key")); key != "" {
				got = append(got, str(get(e, "name"))+"="+key)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, wantKeys[name]) {
			t.Errorf("%s reads Secret keys %v, want %v", name, got, wantKeys[name])
		}
	}
}

func TestKustomizationListsEveryManifest(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("k8s", "*.yaml"))
	var kustomization doc
	for _, f := range files {
		if filepath.Base(f) == "kustomization.yaml" {
			kustomization = readDocs(t, f)[0]
		}
	}
	listed := strs(get(kustomization, "resources"))
	for _, f := range files {
		base := filepath.Base(f)
		if base != "kustomization.yaml" && !slices.Contains(listed, base) {
			t.Errorf("kustomization does not list %s", base)
		}
	}
}

func TestNothingSecretOrLocalIsCommitted(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() == ".env" {
			t.Error("a real .env file is present in deploy/")
		}
	}
	bad := regexp.MustCompile(`/Users/|/home/[a-z]|C:\\Users|password\s*[:=]\s*[^\s$#]|sk-ant-|BEGIN [A-Z ]*PRIVATE KEY`)
	err = filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(p, "_test.go") {
			return err
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if bad.MatchString(line) && !strings.Contains(line, "POSTGRES_PASSWORD") {
				t.Errorf("%s: suspicious line %q", p, line)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// -- GitHub Actions workflows ------------------------------------------------

var pinnedActions = map[string]*regexp.Regexp{
	"actions/checkout":          regexp.MustCompile(`^v7$`),
	"actions/setup-go":          regexp.MustCompile(`^v7$`),
	"actions/upload-artifact":   regexp.MustCompile(`^v7$`),
	"actions/download-artifact": regexp.MustCompile(`^v8$`),
	"astral-sh/setup-uv":        regexp.MustCompile(`^[0-9a-f]{40}$`),
}

func workflowFiles(t *testing.T) map[string]doc {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", ".github", "workflows", "*.yml"))
	if err != nil || len(files) != 2 {
		t.Fatalf("workflow files = %v, %v", files, err)
	}
	out := map[string]doc{}
	for _, f := range files {
		out[filepath.Base(f)] = readDocs(t, f)[0]
	}
	return out
}

func steps(wf doc) []doc {
	var out []doc
	jobs, _ := wf["jobs"].(doc)
	for _, j := range jobs {
		for _, s := range list(get(j, "steps")) {
			if sd, ok := s.(doc); ok {
				out = append(out, sd)
			}
		}
	}
	return out
}

func TestWorkflowsUsePinnedActionsAndSafeTriggers(t *testing.T) {
	for name, wf := range workflowFiles(t) {
		if get(wf, "permissions") == nil {
			t.Errorf("%s: permissions are not declared", name)
		}
		on, _ := wf["on"].(doc)
		if _, risky := on["pull_request_target"]; risky {
			t.Errorf("%s: pull_request_target runs fork code with secrets", name)
		}
		for _, s := range steps(wf) {
			uses := str(s["uses"])
			if uses == "" {
				continue
			}
			action, ref, _ := strings.Cut(uses, "@")
			want, known := pinnedActions[action]
			if !known {
				t.Errorf("%s: unexpected action %s", name, uses)
				continue
			}
			ref, _, _ = strings.Cut(ref, " ")
			if !want.MatchString(ref) {
				t.Errorf("%s: %s is not pinned as expected (%s)", name, uses, want)
			}
		}
	}
}

func TestCIWorkflowRunsGoAndPythonChecks(t *testing.T) {
	wf := workflowFiles(t)["ci.yml"]
	text, _ := os.ReadFile(filepath.Join("..", ".github", "workflows", "ci.yml"))
	for _, want := range []string{
		"CRUCIBLE_TEST_PG: postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable",
		"make lint", "make test-race",
		"uv sync --locked", "uv run --locked pytest -q", "uv run --locked mypy",
		"uv run --locked ruff check .", "sdk/python", "examples/booking/agent",
	} {
		if !strings.Contains(string(text), want) {
			t.Errorf("ci.yml lacks %q", want)
		}
	}
	if get(wf, "jobs", "go", "services", "postgres") == nil {
		t.Error("the go job has no postgres service")
	}
}

func TestExampleWorkflow(t *testing.T) {
	wf := workflowFiles(t)["crucible-example.yml"]
	raw, _ := os.ReadFile(filepath.Join("..", ".github", "workflows", "crucible-example.yml"))
	text := string(raw)
	for _, want := range []string{
		"GITHUB_STEP_SUMMARY",
		"crucible\" compare baseline",
		"run-id: ${{ steps.baseline.outputs.run_id }}",
		"github-token: ${{ github.token }}",
		"actions/workflows/crucible-example.yml/runs?branch=main&status=success",
		"::notice title=crucible-example skipped",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("crucible-example.yml lacks %q", want)
		}
	}
	if perms, _ := get(wf, "permissions").(doc); perms["actions"] != "read" || perms["contents"] != "read" {
		t.Errorf("permissions = %v", perms)
	}
	// The key may be read only from the secret, and only by the steps that need it.
	for _, s := range steps(wf) {
		for k, v := range envMap(s["env"]) {
			if k == "ANTHROPIC_API_KEY" && v != "${{ secrets.ANTHROPIC_API_KEY }}" {
				t.Errorf("step %v sets ANTHROPIC_API_KEY from %q", s["name"], v)
			}
		}
	}
	if jobEnv := envMap(get(wf, "jobs", "example", "env")); jobEnv["ANTHROPIC_API_KEY"] != "" {
		t.Error("the model API key must not be exposed to every step of the job")
	}
	// Every crucible subcommand the workflow invokes is a documented one.
	for _, m := range regexp.MustCompile(`bin/crucible"? (\w+)`).FindAllStringSubmatch(text, -1) {
		if !slices.Contains(subcommands, m[1]) {
			t.Errorf("crucible-example.yml runs undocumented subcommand %q", m[1])
		}
	}
	if !strings.Contains(text, "--env ci") {
		t.Error("the example run must use the ci environment")
	}
}

// checkWorkerPolicyMount checks that the compose worker's policy file is
// mounted read-only from a policy in this directory.
func checkWorkerPolicyMount(t *testing.T, path string, volumes []string) {
	t.Helper()
	if path == "" {
		t.Error("worker has no CRUCIBLE_WORKER_POLICY_FILE")
		return
	}
	for _, v := range volumes {
		parts := strings.Split(v, ":")
		if len(parts) == 3 && parts[1] == path && parts[2] == "ro" {
			raw, err := os.ReadFile(parts[0])
			if err != nil {
				t.Fatal(err)
			}
			checkPolicy(t, parts[0], raw)
			return
		}
	}
	t.Errorf("worker policy %s is not mounted read-only (volumes %v)", path, volumes)
}

// checkPolicy loads a worker policy exactly as the worker does.
func checkPolicy(t *testing.T, where string, raw []byte) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "worker-policy.yaml")
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runner.LoadWorkerPolicy(p); err != nil {
		t.Errorf("%s is not a valid worker policy: %v", where, err)
	}
}
