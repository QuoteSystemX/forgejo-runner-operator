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
