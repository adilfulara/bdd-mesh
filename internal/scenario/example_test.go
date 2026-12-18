package scenario_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

type record struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	ParentID string `json:"parent_id,omitempty"`
	Ready    bool   `json:"ready"`
}

// newRecordsServer starts an in-memory HTTP records API. A record becomes ready on its second
// GET so Eventually retries at least once.
func newRecordsServer() *httptest.Server {
	var mu sync.Mutex
	nextID := 0
	records := map[string]*record{}
	reads := map[string]int{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /records", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name     string `json:"name"`
			ParentID string `json:"parent_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		nextID++
		rec := &record{
			ID:       fmt.Sprintf("rec-%d", nextID),
			Name:     req.Name,
			ParentID: req.ParentID,
		}
		records[rec.ID] = rec
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rec)
	})
	mux.HandleFunc("GET /records/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		mu.Lock()
		rec, ok := records[id]
		if !ok {
			mu.Unlock()
			http.NotFound(w, r)
			return
		}
		reads[id]++
		if reads[id] >= 2 {
			rec.Ready = true
		}
		out := *rec
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("DELETE /records/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		mu.Lock()
		delete(records, id)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return httptest.NewServer(mux)
}

type recordsAPI struct {
	baseURL string
	client  *http.Client
}

func (a *recordsAPI) Create(ctx context.Context, name, parentID string) (record, error) {
	body, err := json.Marshal(map[string]string{"name": name, "parent_id": parentID})
	if err != nil {
		return record{}, err
	}
	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, a.baseURL+"/records", bytes.NewReader(body),
	)
	if err != nil {
		return record{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return record{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return record{}, fmt.Errorf("create %s: HTTP %d", name, resp.StatusCode)
	}
	var rec record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		return record{}, err
	}
	return rec, nil
}

func (a *recordsAPI) Get(ctx context.Context, id string) (record, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.baseURL+"/records/"+id, nil)
	if err != nil {
		return record{}, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return record{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return record{}, fmt.Errorf("get %s: HTTP %d", id, resp.StatusCode)
	}
	var rec record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		return record{}, err
	}
	return rec, nil
}

func (a *recordsAPI) Delete(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, a.baseURL+"/records/"+id, nil)
	if err != nil {
		return err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("delete %s: HTTP %d", id, resp.StatusCode)
	}
	return nil
}

// Example demonstrates the scenario lifecycle against a small HTTP records API:
//
//	Given a record "parent" is created
//	And a record "child" is created under "parent"
//	Then the records "parent" and "child" are eventually ready
func Example() {
	srv := newRecordsServer()
	defer srv.Close()
	api := &recordsAPI{baseURL: srv.URL, client: srv.Client()}

	ctx := context.Background()
	sc := scenario.NewScenario(ctx, scenario.Options{Timeout: 5 * time.Second})

	// Given a record "parent" is created
	_, err := scenario.Go(sc, "parent", func(ctx context.Context) (record, error) {
		rec, err := api.Create(ctx, "parent-"+sc.Suffix(), "")
		if err != nil {
			return record{}, err
		}
		sc.Cleanup("delete parent", func(ctx context.Context) error {
			return api.Delete(ctx, rec.ID)
		})
		return rec, nil
	})
	if err != nil {
		panic(err)
	}

	// And a record "child" is created under "parent"
	parent, err := scenario.Find[record](sc, "parent")
	if err != nil {
		panic(err)
	}
	_, err = scenario.Go(sc, "child", func(ctx context.Context) (record, error) {
		p, err := parent.Result(ctx)
		if err != nil {
			return record{}, err
		}
		rec, err := api.Create(ctx, "child-"+sc.Suffix(), p.ID)
		if err != nil {
			return record{}, err
		}
		sc.Cleanup("delete child", func(ctx context.Context) error {
			return api.Delete(ctx, rec.ID)
		})
		return rec, nil
	})
	if err != nil {
		panic(err)
	}

	// Then the records "parent" and "child" are eventually ready
	if err := sc.Wait(ctx); err != nil {
		panic(err)
	}
	for _, name := range []string{"parent", "child"} {
		res, err := scenario.Find[record](sc, name)
		if err != nil {
			panic(err)
		}
		rec, err := res.Result(ctx)
		if err != nil {
			panic(err)
		}
		err = sc.Eventually(
			ctx,
			name+" is ready",
			func(ctx context.Context, _ int) error {
				cur, err := api.Get(ctx, rec.ID)
				if err != nil {
					return err
				}
				if !cur.Ready {
					return fmt.Errorf("%s not ready", name)
				}
				return nil
			},
			scenario.Every(time.Millisecond),
			scenario.Within(time.Second),
		)
		if err != nil {
			panic(err)
		}
	}

	if err := sc.Teardown(ctx); err != nil {
		panic(err)
	}

	for _, l := range sc.Report().Lines {
		fmt.Printf("%s %s: %s\n", l.Kind, l.Name, l.Status)
	}

	// Output:
	// work parent: passed
	// work child: passed
	// check parent is ready: passed
	// check child is ready: passed
	// cleanup delete child: passed
	// cleanup delete parent: passed
}
