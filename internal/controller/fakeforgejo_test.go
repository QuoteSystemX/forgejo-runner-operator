package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"

	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

// fakeForgejo is an in-memory Forgejo runner API for one instance-scope token.
type fakeForgejo struct {
	*httptest.Server

	mu      sync.Mutex
	nextID  int64
	runners map[int64]*forgejo.Runner
	deleted []int64
	jobs    []forgejo.Job
	// runs are the workflow runs, by ID. forbidRuns makes questions about them
	// answer 403, like a token without read:repository.
	runs       map[int64]fakeRun
	forbidRuns bool
	runReads   []string
	// oneJob is the only job that can be asked for by its ID.
	oneJob forgejo.Job
	// reruns counts how often it was started again. It needs the job to have failed.
	reruns     int
	rerunsFail int // HTTP status instead of a rerun
	// failRegister makes registration answer 500.
	failRegister bool
	// forbid makes every request answer 403, like a token that doesn't own the scope.
	forbid   bool
	notFound bool
	// declared are the labels the runners reported, by runner ID. declares
	// counts the reports.
	declared map[int64][]string
	declares int
	// declareCode, if set, is the answer to every report.
	declareCode int
}

type fakeRun struct {
	forgejo.Run
	jobs []forgejo.Job
}

func newFakeForgejo() *fakeForgejo {
	f := &fakeForgejo{runners: map[int64]*forgejo.Runner{}, declared: map[int64][]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	return f
}

const fakeRunnersPath = "/api/v1/admin/actions/runners"

func (f *fakeForgejo) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/api/actions/runner.v1.RunnerService/Declare" {
		f.serveDeclare(w, r)
		return
	}
	if r.URL.Path == "/api/actions/runner.v1.RunnerService/UpdateTask" {
		f.serveUpdateTask(w, r)
		return
	}
	if r.Header.Get("Authorization") != "token test-token" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if f.notFound {
		http.NotFound(w, r)
		return
	}
	if f.forbid {
		http.Error(w, `{"message":"user should be the owner of the repo"}`, http.StatusForbidden)
		return
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, "/api/v1/repos/"); ok {
		f.serveRun(w, r, rest)
		return
	}
	rest, ok := strings.CutPrefix(r.URL.Path, fakeRunnersPath)
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch {
	case rest == "/jobs" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, f.jobs)
	case rest == "" && r.Method == http.MethodPost:
		if f.failRegister {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		var body struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			Ephemeral   bool   `json:"ephemeral"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.nextID++
		id := f.nextID
		f.runners[id] = &forgejo.Runner{
			ID: id, UUID: fmt.Sprintf("uuid-%d", id), Name: body.Name,
			Description: body.Description, Ephemeral: body.Ephemeral, Status: "offline",
		}
		writeJSON(w, http.StatusCreated, forgejo.Registration{ID: id, UUID: fmt.Sprintf("uuid-%d", id), Token: fmt.Sprintf("token-%d", id)})
	case rest == "" && r.Method == http.MethodGet:
		out := []forgejo.Runner{}
		if r.URL.Query().Get("page") == "1" {
			for _, rn := range f.runners {
				out = append(out, *rn)
			}
		}
		writeJSON(w, http.StatusOK, out)
	default:
		id, err := strconv.ParseInt(strings.TrimPrefix(rest, "/"), 10, 64)
		rn, found := f.runners[id]
		if err != nil || !found {
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, rn)
		case http.MethodDelete:
			delete(f.runners, id)
			f.deleted = append(f.deleted, id)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

// serveRun answers <owner>/<name>/actions/runs/<id>, /jobs below it, and
// <owner>/<name>/actions/jobs/<id>.
func (f *fakeForgejo) serveRun(w http.ResponseWriter, r *http.Request, path string) {
	f.runReads = append(f.runReads, path)
	if f.forbidRuns {
		http.Error(w, `{"message":"token does not have at least one of required scope(s)"}`, http.StatusForbidden)
		return
	}
	if f.oneJob.ID != 0 && path == fmt.Sprintf("acme/web/actions/jobs/%d", f.oneJob.ID) {
		writeJSON(w, http.StatusOK, f.oneJob)
		return
	}
	if r.Method == http.MethodPost && path == fmt.Sprintf("acme/web/actions/jobs/%d/rerun", f.oneJob.ID) {
		switch {
		case f.rerunsFail != 0:
			http.Error(w, "{}", f.rerunsFail)
		case f.oneJob.Status != forgejo.JobStatusFailure:
			http.Error(w, "job is still running", http.StatusBadRequest)
		default:
			f.reruns++
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	_, idAndRest, _ := strings.Cut(path, "/actions/runs/")
	idText, jobs := strings.CutSuffix(idAndRest, "/jobs")
	id, _ := strconv.ParseInt(idText, 10, 64)
	run, ok := f.runs[id]
	switch {
	case !ok:
		http.NotFound(w, r)
	case jobs:
		writeJSON(w, http.StatusOK, run.jobs)
	default:
		writeJSON(w, http.StatusOK, run.Run)
	}
}

// readsOfRuns returns the questions about runs since the last call.
func (f *fakeForgejo) readsOfRuns() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	reads := f.runReads
	f.runReads = nil
	return reads
}

func (f *fakeForgejo) setRuns(forbid bool, runs map[int64]fakeRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs, f.forbidRuns = runs, forbid
}

// serveUpdateTask ends the one job in the name of its runner.
func (f *fakeForgejo) serveUpdateTask(w http.ResponseWriter, r *http.Request) {
	var body struct {
		State struct{ ID, Result string }
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.State.ID != fmt.Sprint(f.oneJob.TaskID) || body.State.Result != "RESULT_FAILURE" ||
		r.Header.Get("x-runner-uuid") == "" || !strings.HasPrefix(r.Header.Get("x-runner-token"), "token-") {
		http.Error(w, "{}", http.StatusUnauthorized)
		return
	}
	f.oneJob.Status = forgejo.JobStatusFailure
	writeJSON(w, http.StatusOK, struct{}{})
}

func (f *fakeForgejo) setOneJob(job forgejo.Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.oneJob = job
}

// serveDeclare is the runner API: the runner's own credentials, no API token.
func (f *fakeForgejo) serveDeclare(w http.ResponseWriter, r *http.Request) {
	if f.declareCode != 0 {
		http.Error(w, "refused", f.declareCode)
		return
	}
	for id, rn := range f.runners {
		if rn.UUID == "" || rn.UUID != r.Header.Get("x-runner-uuid") ||
			r.Header.Get("x-runner-token") != fmt.Sprintf("token-%d", id) {
			continue
		}
		var body struct {
			Labels []string `json:"labels"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.declared[id] = body.Labels
		f.declares++
		writeJSON(w, http.StatusOK, struct{}{})
		return
	}
	http.Error(w, `{"code":"unauthenticated","message":"unregistered runner"}`, http.StatusUnauthorized)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (f *fakeForgejo) runner(id int64) (forgejo.Runner, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rn, ok := f.runners[id]
	if !ok {
		return forgejo.Runner{}, false
	}
	return *rn, true
}

// permanent returns the IDs and declared labels of the non-ephemeral runners.
func (f *fakeForgejo) permanent() map[int64][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[int64][]string{}
	for id, rn := range f.runners {
		if !rn.Ephemeral {
			out[id] = f.declared[id]
		}
	}
	return out
}

func (f *fakeForgejo) setDeclareCode(code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.declareCode = code
}

func (f *fakeForgejo) declareCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.declares
}

func (f *fakeForgejo) setRunnerStatus(id int64, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rn, ok := f.runners[id]; ok {
		rn.Status = status
	}
}

// removeRunner drops a runner the way Forgejo does when its job is over.
func (f *fakeForgejo) removeRunner(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.runners, id)
}

// setNotFound makes every call answer 404, like a proxy without its backend.
func (f *fakeForgejo) setNotFound(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notFound = on
}

func (f *fakeForgejo) wasDeleted(id int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, d := range f.deleted {
		if d == id {
			return true
		}
	}
	return false
}

func (f *fakeForgejo) registered() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int(f.nextID)
}

func (f *fakeForgejo) setJobs(jobs ...forgejo.Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs = jobs
}

func (f *fakeForgejo) setForbid(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forbid = v
}

// addRunner registers a runner directly, as if someone else (or a crashed
// operator) had.
func (f *fakeForgejo) addRunner(name, description string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	f.runners[f.nextID] = &forgejo.Runner{ID: f.nextID, Name: name, Description: description, Ephemeral: true, Status: "idle"}
	return f.nextID
}
