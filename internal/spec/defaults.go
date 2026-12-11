package spec

import (
	"net"
	"strings"
)

// Built-in defaults. They are part of the specification contract: changing
// one changes the meaning of existing scenario files.
const (
	DefaultTrialCount       = 10
	DefaultTrialParallel    = 1
	DefaultMaxErrors        = 3
	DefaultConfidence       = 0.95
	DefaultSessionTimeout   = Duration("5m")
	DefaultTrialTimeout     = Duration("15m")
	DefaultSetupTimeout     = Duration("60s")
	DefaultProbeTimeout     = Duration("30s")
	DefaultQuiesceTimeout   = Duration("2s")
	DefaultUpstreamTimeout  = Duration("120s")
	DefaultPluginStart      = Duration("10s")
	DefaultHoldFor          = Duration("60s")
	DefaultRetryAfter       = Duration("1s")
	DefaultSchedSettle      = Duration("20ms")
	DefaultSchedStall       = Duration("30s")
	DefaultPCTDepth         = 2
	DefaultPCTMaxSteps      = 64
	DefaultMaxBodyBytes     = 16 << 20
	DefaultProxyBind        = "127.0.0.1"
	DefaultRunDir           = ".crucible/runs"
	DefaultSequentialAlpha  = 0.05
	DefaultSequentialBeta   = 0.10
	DefaultSequentialMin    = 5
	DefaultFDR              = 0.05
	DefaultCompareAlpha     = 0.05
	DefaultRetryStormMax    = 5
	DefaultRetryStormWindow = Duration("10s")
	// DefaultRetryStormTolerance absorbs the delay between delivering a
	// response and journaling it (blob writes, journal contention).
	DefaultRetryStormTolerance = Duration("100ms")
	CriterionObserved          = "observed"
	CriterionLowerBound        = "lower-bound"
	IntervalWilson             = "wilson"
	IntervalClopperPearson     = "clopper-pearson"
	CompareBarnard             = "barnard"
	CompareFisher              = "fisher"
	VolatileAuto               = "auto"
	VolatileOff                = "off"
	ReportJSON                 = "json"
	ReportJUnit                = "junit"
	ReportMarkdown             = "markdown"
	UncertainTimeout           = "timeout"
	UncertainReset             = "reset"
	UncertainError             = "error"
	MalformedInvalidJSON       = "invalid-json"
	MalformedWrongType         = "wrong-content-type"
	MalformedEmpty             = "empty"
	LatencyPhaseRequest        = "request"
	LatencyPhaseResponse       = "response"
	RetryAfterSeconds          = "seconds"
	RetryAfterHTTPDate         = "http-date"
	ProviderAnthropic          = "anthropic"
	DriverPostgres             = "postgres"
)

// ApplyDefaults fills unset fields. Project defaults (may be nil) are applied
// before built-in defaults.
func (s *Scenario) ApplyDefaults(p *Project) {
	sp := &s.Spec
	for i := range sp.Sessions {
		ss := &sp.Sessions[i]
		if ss.Replicas == 0 {
			ss.Replicas = 1
		}
		if ss.Timeout == "" {
			ss.Timeout = DefaultSessionTimeout
		}
	}
	for i := range sp.Setup {
		defaultStep(&sp.Setup[i])
	}
	for i := range sp.Teardown {
		defaultStep(&sp.Teardown[i])
	}
	for i := range sp.Probes {
		pr := &sp.Probes[i]
		if len(pr.When) == 0 {
			pr.When = []Phase{PhaseBefore, PhaseAfter}
		}
		if pr.HTTP != nil {
			pr.HTTP.Method = upperOr(pr.HTTP.Method, "GET")
		}
	}
	for i := range sp.Operations {
		sp.Operations[i].Method = strings.ToUpper(sp.Operations[i].Method)
	}
	for i := range sp.Faults {
		f := &sp.Faults[i]
		if f.Scope == "" {
			f.Scope = ScopeTrial
		}
		f.Match.Method = strings.ToUpper(f.Match.Method)
		defaultAction(&f.Action)
	}
	if sp.Claims == nil {
		sp.Claims = &ClaimSpec{}
	}
	if sp.Claims.Source == "" {
		sp.Claims.Source = ClaimsStructured
	}
	if sp.Claims.LLM != nil && sp.Claims.LLM.APIKeyEnv == "" {
		sp.Claims.LLM.APIKeyEnv = "ANTHROPIC_API_KEY"
	}
	if sp.Claims.LLM != nil && sp.Claims.LLM.MaxTokens == 0 {
		sp.Claims.LLM.MaxTokens = 4096
	}
	for i := range sp.Assertions {
		a := &sp.Assertions[i]
		if a.Scope == "" {
			a.Scope = AssertTrial
		}
		if a.Severity == "" {
			a.Severity = SeverityError
		}
	}
	if sp.Analyzers == nil {
		sp.Analyzers = &Analyzers{}
	}
	if rs := sp.Analyzers.RetryStorm; rs != nil {
		if rs.MaxAttempts == 0 {
			rs.MaxAttempts = DefaultRetryStormMax
		}
		if rs.Window == "" {
			rs.Window = DefaultRetryStormWindow
		}
		if rs.Tolerance == "" {
			rs.Tolerance = DefaultRetryStormTolerance
		}
	}
	if c := sp.Concurrency; c != nil {
		if c.Strategy == "" {
			c.Strategy = StrategyNone
		}
		if c.Depth == 0 {
			c.Depth = DefaultPCTDepth
		}
		if c.Settle == "" {
			c.Settle = DefaultSchedSettle
		}
		if c.StallTimeout == "" {
			c.StallTimeout = DefaultSchedStall
		}
		if c.MaxSteps == 0 {
			c.MaxSteps = DefaultPCTMaxSteps
		}
	}
	if p != nil {
		mergeTrials(&sp.Trials, p.Spec.Defaults.Trials)
	}
	defaultTrials(&sp.Trials, p)
	if sp.Concurrency != nil && sp.Concurrency.MaxSchedules == 0 {
		sp.Concurrency.MaxSchedules = sp.Trials.Count
	}
	if sp.Replay == nil {
		sp.Replay = &ReplaySpec{}
	}
	if sp.Replay.Volatile == "" {
		sp.Replay.Volatile = VolatileAuto
	}
	t := &sp.Timeouts
	t.Trial = durOr(t.Trial, DefaultTrialTimeout)
	t.Setup = durOr(t.Setup, DefaultSetupTimeout)
	t.Probe = durOr(t.Probe, DefaultProbeTimeout)
	t.Quiesce = durOr(t.Quiesce, DefaultQuiesceTimeout)
}

func defaultStep(st *Step) {
	if st.HTTP != nil {
		st.HTTP.Method = strings.ToUpper(st.HTTP.Method)
	}
}

func defaultAction(a *FaultActionSpec) {
	switch a.Type {
	case FaultLatency:
		if a.Phase == "" {
			a.Phase = LatencyPhaseRequest
		}
	case FaultError:
		if a.Status == 0 {
			a.Status = 503
		}
	case FaultThrottle:
		if a.Status == 0 {
			a.Status = 429
		}
		a.RetryAfter = durOr(a.RetryAfter, DefaultRetryAfter)
		if a.RetryAfterFormat == "" {
			a.RetryAfterFormat = RetryAfterSeconds
		}
	case FaultTimeout:
		a.HoldFor = durOr(a.HoldFor, DefaultHoldFor)
	case FaultUncertain:
		if a.Mode == "" {
			a.Mode = UncertainTimeout
		}
		if a.Mode == UncertainTimeout {
			a.HoldFor = durOr(a.HoldFor, DefaultHoldFor)
		}
		if a.Mode == UncertainError && a.Status == 0 {
			a.Status = 504
		}
	case FaultMalformed:
		if a.Mode == "" {
			a.Mode = MalformedInvalidJSON
		}
	}
}

func mergeTrials(dst *Trials, src Trials) {
	if dst.Count == 0 {
		dst.Count = src.Count
	}
	if dst.Parallel == 0 {
		dst.Parallel = src.Parallel
	}
	if dst.Sequential == nil && src.Sequential != nil {
		c := *src.Sequential
		dst.Sequential = &c
	}
	if dst.Pass == nil && src.Pass != nil {
		c := *src.Pass
		dst.Pass = &c
	}
	if dst.MaxErrors == nil && src.MaxErrors != nil {
		v := *src.MaxErrors
		dst.MaxErrors = &v
	}
	if dst.Seed == "" {
		dst.Seed = src.Seed
	}
}

func defaultTrials(t *Trials, p *Project) {
	if t.Count == 0 {
		t.Count = DefaultTrialCount
	}
	if t.Parallel == 0 {
		t.Parallel = DefaultTrialParallel
	}
	if t.MaxErrors == nil {
		v := DefaultMaxErrors
		t.MaxErrors = &v
	}
	if t.Sequential != nil {
		if t.Sequential.Alpha == 0 {
			t.Sequential.Alpha = DefaultSequentialAlpha
		}
		if t.Sequential.Beta == 0 {
			t.Sequential.Beta = DefaultSequentialBeta
		}
		if t.Sequential.MinTrials == 0 {
			// A small budget lowers the default rather than making an
			// otherwise valid scenario invalid (minTrials <= count).
			t.Sequential.MinTrials = min(DefaultSequentialMin, t.Count)
		}
	}
	if t.Pass == nil {
		t.Pass = &PassCriterion{}
	}
	if t.Pass.Criterion == "" {
		t.Pass.Criterion = CriterionObserved
	}
	if t.Pass.MinRate == nil {
		one := 1.0
		t.Pass.MinRate = &one
	}
	if t.Pass.Confidence == 0 {
		t.Pass.Confidence = DefaultConfidence
		if p != nil && p.Spec.Statistics.Confidence != 0 {
			t.Pass.Confidence = p.Spec.Statistics.Confidence
		}
	}
	if t.Pass.Interval == "" {
		t.Pass.Interval = IntervalWilson
		if p != nil && p.Spec.Statistics.Interval != "" {
			t.Pass.Interval = p.Spec.Statistics.Interval
		}
	}
}

// ApplyDefaults fills unset environment fields.
func (e *Environment) ApplyDefaults() {
	sp := &e.Spec
	for i := range sp.Upstreams {
		u := &sp.Upstreams[i]
		if u.Kind == "" {
			u.Kind = UpstreamHTTP
		}
		if u.Designation == "" {
			u.Designation = sp.Designation
		}
		u.Timeout = durOr(u.Timeout, DefaultUpstreamTimeout)
	}
	for i := range sp.Databases {
		d := &sp.Databases[i]
		if d.Driver == "" {
			d.Driver = DriverPostgres
		}
		if d.Designation == "" {
			d.Designation = sp.Designation
		}
	}
	for i := range sp.Plugins {
		sp.Plugins[i].StartTimeout = durOr(sp.Plugins[i].StartTimeout, DefaultPluginStart)
	}
	if sp.Proxy.Attribution == "" {
		sp.Proxy.Attribution = AttributionListener
	}
	if sp.Proxy.Bind == "" {
		sp.Proxy.Bind = DefaultProxyBind
	}
	if sp.Proxy.MaxBodyBytes == 0 {
		sp.Proxy.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if sp.Limits.ConcurrencyKey == "" {
		sp.Limits.ConcurrencyKey = e.Metadata.Name
	}
}

// ApplyDefaults fills unset project fields.
func (p *Project) ApplyDefaults() {
	sp := &p.Spec
	if sp.RunDir == "" {
		sp.RunDir = DefaultRunDir
	}
	st := &sp.Statistics
	if st.Confidence == 0 {
		st.Confidence = DefaultConfidence
	}
	if st.Interval == "" {
		st.Interval = IntervalWilson
	}
	if st.Compare.Test == "" {
		st.Compare.Test = CompareBarnard
	}
	if st.Compare.FDR == 0 {
		st.Compare.FDR = DefaultFDR
	}
	if st.Compare.Alpha == 0 {
		st.Compare.Alpha = DefaultCompareAlpha
	}
	if len(st.PassK) == 0 {
		st.PassK = []int{1}
	}
	if len(sp.Reports.Formats) == 0 {
		sp.Reports.Formats = []string{ReportJSON, ReportJUnit, ReportMarkdown}
	}
}

// DefaultProject returns a project with only built-in defaults, used when no
// crucible.yaml exists.
func DefaultProject() *Project {
	p := &Project{APIVersion: APIVersion, Kind: KindProject, Metadata: Metadata{Name: "default"}}
	p.ApplyDefaults()
	return p
}

func durOr(d, def Duration) Duration {
	if d == "" {
		return def
	}
	return d
}

func upperOr(s, def string) string {
	if s == "" {
		return def
	}
	return strings.ToUpper(s)
}

// SessionKeys returns every session key of the scenario in declaration
// order: name#0..name#(replicas-1) for each session.
func (s *Scenario) SessionKeys() []string {
	var keys []string
	for _, ss := range s.Spec.Sessions {
		for r := 0; r < ss.Replicas; r++ {
			keys = append(keys, ss.Name+"#"+itoa(r))
		}
	}
	return keys
}

// Upstream returns the named upstream declaration.
func (e *Environment) Upstream(name string) (*Upstream, bool) {
	for i := range e.Spec.Upstreams {
		if e.Spec.Upstreams[i].Name == name {
			return &e.Spec.Upstreams[i], true
		}
	}
	return nil, false
}

// FixedListen reports the host and port an upstream's proxy binds when
// every trial binds that same address: header attribution with a listen
// address whose port is not 0. listen is unused under listener attribution,
// and port 0 asks the kernel for an ephemeral port; neither can collide.
// Malformed addresses are reported by validation and are not fixed here.
func (e *Environment) FixedListen(u *Upstream) (host, port string, ok bool) {
	if u.Listen == "" || e.Spec.Proxy.Attribution != AttributionHeader {
		return "", "", false
	}
	h, p, err := net.SplitHostPort(u.Listen)
	if err != nil || p == "0" {
		return "", "", false
	}
	return h, p, true
}

// FixedListeners lists the scenario's upstreams whose proxies bind a fixed
// address (FixedListen), formatted as "name on host:port". Trials that
// bind them cannot overlap.
func (e *Environment) FixedListeners(sc *Scenario) []string {
	var out []string
	for _, name := range sc.Spec.Upstreams {
		if u, ok := e.Upstream(name); ok {
			if _, _, fixed := e.FixedListen(u); fixed {
				out = append(out, name+" on "+u.Listen)
			}
		}
	}
	return out
}

// Database returns the named database declaration.
func (e *Environment) Database(name string) (*Database, bool) {
	for i := range e.Spec.Databases {
		if e.Spec.Databases[i].Name == name {
			return &e.Spec.Databases[i], true
		}
	}
	return nil, false
}

// Plugin returns the named plugin declaration.
func (e *Environment) Plugin(name string) (*PluginDef, bool) {
	for i := range e.Spec.Plugins {
		if e.Spec.Plugins[i].Name == name {
			return &e.Spec.Plugins[i], true
		}
	}
	return nil, false
}

// Operation returns the named operation.
func (s *Scenario) Operation(name string) (*Operation, bool) {
	for i := range s.Spec.Operations {
		if s.Spec.Operations[i].Name == name {
			return &s.Spec.Operations[i], true
		}
	}
	return nil, false
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}
