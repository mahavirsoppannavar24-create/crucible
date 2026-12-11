package dist

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

const maxMissingBody = 8 << 20

// Handler returns the coordinator API (see the package documentation and
// the endpoint table in the design). It does not start background loops;
// run Run alongside it.
//
// Requests made by web browsers are refused on every path (refuseBrowser),
// POSTs must declare application/json (requireJSON), and an endpoint class
// without a token admits only loopback peers addressing a loopback host
// (requireLoopback). Together these keep a coordinator running without
// tokens on a developer machine out of reach of the pages that machine's
// browser visits: submitting a run makes every worker execute the
// submitted environment's target command.
func (c *Coordinator) Handler() http.Handler {
	client := tokenSet{c.cfg.ClientToken}
	worker := tokenSet{c.cfg.WorkerToken}
	either := tokenSet{c.cfg.ClientToken, c.cfg.WorkerToken}
	mux := http.NewServeMux()
	route := func(pattern string, auth tokenSet, h func(w http.ResponseWriter, r *http.Request) error) {
		mux.Handle(pattern, c.endpoint(auth, h))
	}
	route("POST /v1/runs", client, c.handleSubmit)
	route("GET /v1/runs", client, c.handleList)
	route("GET /v1/runs/{id}", client, c.handleGet)
	route("GET /v1/runs/{id}/wait", client, c.handleWait)
	route("POST /v1/runs/{id}/cancel", client, c.handleCancel)
	route("GET /v1/runs/{id}/trials", client, c.handleTrials)
	route("GET /v1/runs/{id}/bundle", either, c.handleBundle)
	route("GET /v1/blobs/{digest}", either, c.handleGetBlob)
	route("POST /v1/blobs/missing", worker, c.handleMissing)
	route("PUT /v1/blobs/{digest}", worker, c.handlePutBlob)
	route("POST /v1/workers/register", worker, c.handleRegister)
	route("POST /v1/leases", worker, c.handleLease)
	route("POST /v1/leases/{token}/heartbeat", worker, c.handleHeartbeat)
	route("POST /v1/leases/{token}/complete", worker, c.handleComplete)
	route("POST /v1/leases/{token}/fail", worker, c.handleFail)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := c.Ready(ctx); err != nil {
			writeError(w, c.log, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, c.log, r, &httpError{status: http.StatusNotFound, kind: errs.KindNotFound,
			msg: "no endpoint " + r.Method + " " + r.URL.Path})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := refuseBrowser(r); err != nil {
			writeError(w, c.log, r, err)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (c *Coordinator) endpoint(auth tokenSet, h func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch auth.authorize(r) {
		case accessDenied:
			w.Header().Set("WWW-Authenticate", `Bearer realm="crucible"`)
			writeError(w, c.log, r, &httpError{status: http.StatusUnauthorized, kind: errs.KindConfig,
				msg: "missing or invalid bearer token", hint: "set CRUCIBLE_COORDINATOR_TOKEN (clients) or CRUCIBLE_WORKER_TOKEN (workers)"})
			return
		case accessOpen:
			if err := requireLoopback(r); err != nil {
				writeError(w, c.log, r, err)
				return
			}
		}
		if r.Method == http.MethodPost {
			if err := requireJSON(r); err != nil {
				writeError(w, c.log, r, err)
				return
			}
		}
		if err := h(w, r); err != nil {
			writeError(w, c.log, r, err)
		}
	})
}

func pathRun(r *http.Request) (ids.RunID, error) {
	id, err := ids.ParseRunID(r.PathValue("id"))
	if err != nil {
		return "", errs.Wrap(errs.KindUsage, "coordinator.api", err, "invalid run id")
	}
	return id, nil
}

func pathToken(r *http.Request) (int64, error) {
	tok, err := strconv.ParseInt(r.PathValue("token"), 10, 64)
	if err != nil || tok <= 0 {
		return 0, errs.Newf(errs.KindUsage, "coordinator.api", "invalid lease token %q", r.PathValue("token"))
	}
	return tok, nil
}

func queryDuration(r *http.Request, name string, def time.Duration) (time.Duration, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, errs.Newf(errs.KindUsage, "coordinator.api", "invalid %s %q (want a duration such as 30s)", name, v)
	}
	return d, nil
}

func (c *Coordinator) handleSubmit(w http.ResponseWriter, r *http.Request) error {
	var req SubmitRequest
	if err := decodeJSON(w, r, maxSubmitBody, &req); err != nil {
		return err
	}
	st, err := c.Submit(r.Context(), &req)
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/runs/"+string(st.Run.ID))
	writeJSON(w, http.StatusCreated, st)
	return nil
}

func (c *Coordinator) handleList(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	f := store.RunFilter{Label: q.Get("label"), State: model.RunState(q.Get("state"))}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 1000 {
			return errs.Newf(errs.KindUsage, "coordinator.api", "invalid limit %q (1-1000)", v)
		}
		f.Limit = n
	}
	runs, err := c.store.ListRuns(r.Context(), f)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, RunList{Runs: runs})
	return nil
}

func (c *Coordinator) handleGet(w http.ResponseWriter, r *http.Request) error {
	id, err := pathRun(r)
	if err != nil {
		return err
	}
	st, err := c.Status(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, st)
	return nil
}

func (c *Coordinator) handleWait(w http.ResponseWriter, r *http.Request) error {
	id, err := pathRun(r)
	if err != nil {
		return err
	}
	timeout, err := queryDuration(r, "timeout", defaultWait)
	if err != nil {
		return err
	}
	st, err := c.Wait(r.Context(), id, r.URL.Query().Get("version"), timeout)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, st)
	return nil
}

func (c *Coordinator) handleCancel(w http.ResponseWriter, r *http.Request) error {
	id, err := pathRun(r)
	if err != nil {
		return err
	}
	if r.ContentLength > 0 {
		return errs.New(errs.KindUsage, "coordinator.api", "cancel takes no request body")
	}
	st, err := c.Cancel(r.Context(), id, "coordinator-client")
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, st)
	return nil
}

func (c *Coordinator) handleTrials(w http.ResponseWriter, r *http.Request) error {
	id, err := pathRun(r)
	if err != nil {
		return err
	}
	trials, err := c.store.ListTrials(r.Context(), id, r.URL.Query().Get("scenario"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, TrialList{Trials: trials})
	return nil
}

func (c *Coordinator) handleBundle(w http.ResponseWriter, r *http.Request) error {
	id, err := pathRun(r)
	if err != nil {
		return err
	}
	b, err := c.store.GetBundle(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, b)
	return nil
}

func (c *Coordinator) handleGetBlob(w http.ResponseWriter, r *http.Request) error {
	d := r.PathValue("digest")
	if _, err := journal.ParseDigest(d); err != nil {
		return errs.Wrap(errs.KindUsage, "coordinator.api", err, "invalid digest")
	}
	data, err := c.store.Blobs().Get(r.Context(), d)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	// Content addressed: the bytes behind a digest never change.
	w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
	return nil
}

func (c *Coordinator) handleMissing(w http.ResponseWriter, r *http.Request) error {
	var req MissingRequest
	if err := decodeJSON(w, r, maxMissingBody, &req); err != nil {
		return err
	}
	if len(req.Digests) > maxDigests {
		return errs.Newf(errs.KindUsage, "coordinator.api", "at most %d digests per request", maxDigests)
	}
	missing, err := pgstore.MissingBlobs(r.Context(), c.pool, req.Digests)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, MissingResponse{Missing: missing})
	return nil
}

func (c *Coordinator) handlePutBlob(w http.ResponseWriter, r *http.Request) error {
	d := r.PathValue("digest")
	if _, err := journal.ParseDigest(d); err != nil {
		return errs.Wrap(errs.KindUsage, "coordinator.api", err, "invalid digest")
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBlobBody))
	if err != nil {
		if isTooLarge(decodeError(err, maxBlobBody)) {
			return decodeError(err, maxBlobBody)
		}
		return errs.Wrap(errs.KindUsage, "coordinator.api", err, "read blob body")
	}
	if err := pgstore.BlobsOn(c.pool).PutDigest(r.Context(), d, data); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (c *Coordinator) handleRegister(w http.ResponseWriter, r *http.Request) error {
	var req RegisterRequest
	if err := decodeJSON(w, r, maxSmallBody, &req); err != nil {
		return err
	}
	if err := c.RegisterWorker(r.Context(), &req); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": req.ID, "leaseTtlMs": c.cfg.LeaseTTL.Milliseconds()})
	return nil
}

func (c *Coordinator) handleLease(w http.ResponseWriter, r *http.Request) error {
	var req LeaseRequest
	if err := decodeJSON(w, r, maxSmallBody, &req); err != nil {
		return err
	}
	var wait time.Duration
	if req.Wait != "" {
		d, err := time.ParseDuration(req.Wait)
		if err != nil || d < 0 {
			return errs.Newf(errs.KindUsage, "coordinator.api", "invalid wait %q (want a duration such as 20s)", req.Wait)
		}
		wait = d
	}
	leases, err := c.Lease(r.Context(), req.Worker, req.Max, wait)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, leases)
	return nil
}

func (c *Coordinator) handleHeartbeat(w http.ResponseWriter, r *http.Request) error {
	tok, err := pathToken(r)
	if err != nil {
		return err
	}
	hb, err := c.Heartbeat(r.Context(), tok)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, hb)
	return nil
}

func (c *Coordinator) handleComplete(w http.ResponseWriter, r *http.Request) error {
	tok, err := pathToken(r)
	if err != nil {
		return err
	}
	var req CompleteRequest
	if err := decodeJSON(w, r, maxResultBody, &req); err != nil {
		return err
	}
	acc, err := c.Complete(r.Context(), tok, &req)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, acc)
	return nil
}

func (c *Coordinator) handleFail(w http.ResponseWriter, r *http.Request) error {
	tok, err := pathToken(r)
	if err != nil {
		return err
	}
	var req FailRequest
	if err := decodeJSON(w, r, maxSmallBody, &req); err != nil {
		return err
	}
	acc, err := c.Fail(r.Context(), tok, &req)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, acc)
	return nil
}
