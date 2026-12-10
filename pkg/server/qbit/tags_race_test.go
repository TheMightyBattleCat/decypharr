package qbit

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// Tags and categories are added by some requests while others list them.
// Run with -race: the lists must be guarded, and every addition must land.
func TestTagsAndCategoriesTakeConcurrentAddsAndReads(t *testing.T) {
	q := &QBit{}
	post := func(h http.HandlerFunc, key, value string) {
		form := url.Values{key: {value}}
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("%s=%s: status %d", key, value, rec.Code)
		}
	}
	get := func(h http.HandlerFunc) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		return rec
	}

	const n = 50
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(4)
		go func() { defer wg.Done(); post(q.handleCreateTags, "tags", fmt.Sprintf("t%d", i)) }()
		go func() { defer wg.Done(); post(q.handleCreateCategory, "category", fmt.Sprintf("c%d", i)) }()
		go func() { defer wg.Done(); get(q.handleGetTags) }()
		go func() { defer wg.Done(); get(q.handleCategories) }()
	}
	wg.Wait()

	var tags []string
	if err := json.Unmarshal(get(q.handleGetTags).Body.Bytes(), &tags); err != nil {
		t.Fatal(err)
	}
	var cats map[string]TorrentCategory
	if err := json.Unmarshal(get(q.handleCategories).Body.Bytes(), &cats); err != nil {
		t.Fatal(err)
	}
	if len(tags) != n || len(cats) != n {
		t.Fatalf("after %d adds each: %d tags, %d categories", n, len(tags), len(cats))
	}
	for i := range n {
		if !slices.Contains(tags, fmt.Sprintf("t%d", i)) {
			t.Errorf("tag t%d lost", i)
		}
		if _, ok := cats[fmt.Sprintf("c%d", i)]; !ok {
			t.Errorf("category c%d lost", i)
		}
	}
}

// A category created over the API must not be written into the
// configuration's own slice.
func TestCreateCategoryLeavesConfigCategoriesAlone(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	backing := make([]string, 1, 4)
	backing[0] = "sonarr"
	cfg.Categories = backing[:1]

	q := New(nil)
	form := url.Values{"category": {"added"}}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	q.handleCreateCategory(httptest.NewRecorder(), req)

	if got := backing[:2][1]; got != "" {
		t.Fatalf("config's category slice was written: %q", got)
	}
	if got := q.categoryList(); !slices.Equal(got, []string{"sonarr", "added"}) {
		t.Fatalf("categories = %v", got)
	}
}
