package arr

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/sirrobot01/decypharr/internal/request"
	"golang.org/x/sync/errgroup"
)

type episode struct {
	Id            int `json:"id"`
	EpisodeFileID int `json:"episodeFileId"`
	Runtime       int `json:"runtime"` // minutes; per-episode override of the series runtime
	SeasonNumber  int `json:"seasonNumber"`
	EpisodeNumber int `json:"episodeNumber"`
}

type sonarrSearch struct {
	Name         string `json:"name"`
	SeasonNumber int    `json:"seasonNumber"`
	SeriesId     int    `json:"seriesId"`
}

type radarrSearch struct {
	Name     string `json:"name"`
	MovieIds []int  `json:"movieIds"`
}

func (a *Arr) GetMedia(ctx context.Context, mediaId string) ([]Content, error) {
	// GetReader series
	type series struct {
		Title   string `json:"title"`
		Id      int    `json:"id"`
		Runtime int    `json:"runtime"` // minutes; fallback when a specific episode has no runtime
	}
	var data []series
	if a.Type == Radarr {
		return a.GetMovies(ctx, mediaId)
	}
	// This is likely Sonarr
	resp, err := a.RequestCtx(ctx, http.MethodGet, fmt.Sprintf("api/v3/series?tvdbId=%s", mediaId), nil, &data)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		// This is likely Radarr
		return a.GetMovies(ctx, mediaId)
	}
	a.Type = Sonarr

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to get series: %s", resp.Status)
	}
	// GetReader series files
	// Every series must answer: a series whose files or episodes cannot be
	// read fails the whole listing, so no caller mistakes it for a series
	// that has no files.
	contents := make([]Content, 0)
	for _, d := range data {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var seriesFiles []seriesFile
		resp, err = a.RequestCtx(ctx, http.MethodGet, fmt.Sprintf("api/v3/episodefile?seriesId=%d", d.Id), nil, &seriesFiles)
		if err = seriesCallErr(resp, err); err != nil {
			return nil, fmt.Errorf("series %q (id %d): episode files: %w", d.Title, d.Id, err)
		}
		var ct Content

		// episodesByFile groups every episode Sonarr has mapped to a given
		// episodeFileId, so a multi-episode file (double episodes, finales)
		// resolves to all of its episodes rather than just the last one seen.
		episodesByFile := make(map[int][]episode)
		ct = Content{
			Title: d.Title,
			Id:    d.Id,
		}
		var episodes []episode
		resp, err = a.RequestCtx(ctx, http.MethodGet, fmt.Sprintf("api/v3/episode?seriesId=%d", d.Id), nil, &episodes)
		if err = seriesCallErr(resp, err); err != nil {
			return nil, fmt.Errorf("series %q (id %d): episodes: %w", d.Title, d.Id, err)
		}
		for _, e := range episodes {
			episodesByFile[e.EpisodeFileID] = append(episodesByFile[e.EpisodeFileID], e)
		}
		files := make([]ContentFile, 0)
		for _, file := range seriesFiles {
			matched := episodesByFile[file.Id]
			eId := 0
			episodeNumber := 0
			if len(matched) > 0 {
				eId = matched[0].Id
				episodeNumber = matched[0].EpisodeNumber
			}
			if file.Id == 0 || file.Path == "" {
				// Skip files without path
				continue
			}
			runtimeSec, episodeCount, confirmed := sonarrExpectedRuntime(matched, d.Runtime, file.Path)
			files = append(files, ContentFile{
				FileId:                file.Id,
				Path:                  file.Path,
				Id:                    d.Id,
				EpisodeId:             eId,
				SeasonNumber:          file.SeasonNumber,
				EpisodeNumber:         episodeNumber,
				Size:                  file.Size,
				RuntimeSec:            runtimeSec,
				EpisodeCount:          episodeCount,
				EpisodeCountConfirmed: confirmed,
			})
		}
		if len(files) == 0 {
			// Skip series without files
			continue
		}
		ct.Files = files
		contents = append(contents, ct)
	}
	return contents, nil
}

// seriesCallErr turns a per-series call's transport or decode error, or a
// non-2xx answer, into an error.
func seriesCallErr(resp *http.Response, err error) error {
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s", resp.Status)
	}
	return nil
}

// multiEpisodeFilenameRe matches an "E01-E02" / "E01E02" / "E01-02" style
// multi-episode span in a release filename.
var multiEpisodeFilenameRe = regexp.MustCompile(`(?i)E(\d{1,3})[-. _]?E?(\d{1,3})`)

// sonarrExpectedRuntime derives a file's expected runtime in seconds and its
// episode count, in preference order:
//  1. the sum of the per-episode runtimes Sonarr reports for the episodes
//     actually mapped to this file - exact, and handles variable-length
//     episodes (finales, anthology shows) correctly.
//  2. seriesRuntimeMin x episode count, when (1) has no usable per-episode
//     runtimes but the file is still mapped to a known set of episodes.
//  3. seriesRuntimeMin x a filename-guessed episode count, when Sonarr has no
//     episode mapped to this file at all (episodeCountConfirmed=false).
//
// Returns runtimeSec=0 when nothing usable is available, signaling "unknown"
// to the caller (ceiling-only check, no ratio comparison).
func sonarrExpectedRuntime(matched []episode, seriesRuntimeMin int, path string) (runtimeSec, episodeCount int, confirmed bool) {
	if len(matched) > 0 {
		episodeCount = len(matched)
		confirmed = true

		sum := 0
		allHaveRuntime := true
		for _, e := range matched {
			if e.Runtime <= 0 {
				allHaveRuntime = false
				break
			}
			sum += e.Runtime * 60
		}
		switch {
		case allHaveRuntime:
			runtimeSec = sum
		case seriesRuntimeMin > 0:
			runtimeSec = seriesRuntimeMin * 60 * episodeCount
		}
		return runtimeSec, episodeCount, confirmed
	}

	episodeCount = multiEpisodeCountFromFilename(filepath.Base(path))
	if seriesRuntimeMin > 0 {
		runtimeSec = seriesRuntimeMin * 60 * episodeCount
	}
	return runtimeSec, episodeCount, false
}

// multiEpisodeCountFromFilename returns the number of episodes spanned by a
// release filename (e.g. "S01E01-E02" -> 2), or 1 when no span is found.
func multiEpisodeCountFromFilename(name string) int {
	m := multiEpisodeFilenameRe.FindStringSubmatch(name)
	if m == nil {
		return 1
	}
	lo, errLo := strconv.Atoi(m[1])
	hi, errHi := strconv.Atoi(m[2])
	if errLo != nil || errHi != nil || hi < lo {
		return 1
	}
	return hi - lo + 1
}

func (a *Arr) GetMovies(ctx context.Context, tvId string) ([]Content, error) {
	var movies []Movie
	resp, err := a.RequestCtx(ctx, http.MethodGet, fmt.Sprintf("api/v3/movie?tmdbId=%s", tvId), nil, &movies)
	if err != nil {
		return nil, err
	}
	// 404 is likely Lidarr or Readarr. Any other non-2xx (a refused key,
	// a proxy error page) is an error too, never an empty library.
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("failed to get movies: %s", resp.Status)
	}
	a.Type = Radarr
	contents := make([]Content, 0)
	for _, movie := range movies {
		if movie.MovieFile.Id == 0 || movie.MovieFile.Path == "" {
			// Skip movies without files
			continue
		}
		ct := Content{
			Title: movie.Title,
			Id:    movie.Id,
		}
		files := make([]ContentFile, 0)

		files = append(files, ContentFile{
			FileId:                movie.MovieFile.Id,
			Id:                    movie.Id,
			Path:                  movie.MovieFile.Path,
			Size:                  movie.MovieFile.Size,
			RuntimeSec:            movie.Runtime * 60,
			EpisodeCount:          1,
			EpisodeCountConfirmed: true,
		})
		ct.Files = files
		contents = append(contents, ct)
	}
	return contents, nil
}

// searchSonarr searches for missing files in the arr
// map ids are series id and season number
func (a *Arr) searchSonarr(ctx context.Context, files []ContentFile) error {
	ids := make(map[string]any)
	for _, f := range files {
		// Join series id and season number
		id := fmt.Sprintf("%d-%d", f.Id, f.SeasonNumber)
		ids[id] = nil
	}

	if ctx == nil {
		ctx = context.Background()
	}
	g, gctx := errgroup.WithContext(ctx)

	// Serialize command POSTs: each one writes to Sonarr's commands table, and
	// SQLite's single writer lock means parallelism here just produces
	// "database is locked" failures in CommandQueueManager.
	g.SetLimit(1)
	for id := range ids {
		g.Go(func() error {
			select {
			case <-gctx.Done():
				return gctx.Err()
			default:
			}

			parts := strings.Split(id, "-")
			if len(parts) != 2 {
				return fmt.Errorf("invalid id: %s", id)
			}
			seriesId, err := strconv.Atoi(parts[0])
			if err != nil {
				return err
			}
			seasonNumber, err := strconv.Atoi(parts[1])
			if err != nil {
				return err
			}
			payload := sonarrSearch{
				Name:         "SeasonSearch",
				SeasonNumber: seasonNumber,
				SeriesId:     seriesId,
			}
			resp, err := a.RequestCtx(gctx, http.MethodPost, "api/v3/command", payload, nil)
			if err != nil {
				return fmt.Errorf("failed to automatic search: %v", err)
			}
			if resp.StatusCode >= 300 || resp.StatusCode < 200 {
				return fmt.Errorf("failed to automatic search. Status Code: %s", resp.Status)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return nil
}

func (a *Arr) searchRadarr(ctx context.Context, files []ContentFile) error {
	ids := make([]int, 0)
	for _, f := range files {
		ids = append(ids, f.Id)
	}
	payload := radarrSearch{
		Name:     "MoviesSearch",
		MovieIds: ids,
	}
	resp, err := a.RequestCtx(ctx, http.MethodPost, "api/v3/command", payload, nil)
	if err != nil {
		return fmt.Errorf("failed to automatic search: %v", err)
	}
	if statusOk := strconv.Itoa(resp.StatusCode)[0] == '2'; !statusOk {
		return fmt.Errorf("failed to automatic search. Status Code: %s", resp.Status)
	}
	return nil
}

// NextEpisode reports the episode immediately following (seasonNumber,
// episodeNumber) in seriesId - same season only; a season boundary (e.g.
// asking for the episode after a season finale) reports found=false rather
// than rolling over into the next season. When the episode already has a
// file, HasFile/FileId/Path/Size are populated so the caller can pre-cache
// it immediately; otherwise the caller should fall back to SearchEpisode to
// have Sonarr grab it.
func (a *Arr) NextEpisode(ctx context.Context, seriesId, seasonNumber, episodeNumber int) (NextEpisodeInfo, bool, error) {
	if a.Type != Sonarr {
		return NextEpisodeInfo{}, false, fmt.Errorf("NextEpisode is only supported for Sonarr")
	}
	var episodes []episode
	if err := a.requestCtxOK(ctx, http.MethodGet, fmt.Sprintf("api/v3/episode?seriesId=%d", seriesId), nil, &episodes); err != nil {
		return NextEpisodeInfo{}, false, err
	}
	for _, e := range episodes {
		if e.SeasonNumber != seasonNumber || e.EpisodeNumber != episodeNumber+1 {
			continue
		}
		info := NextEpisodeInfo{
			EpisodeId:     e.Id,
			SeasonNumber:  e.SeasonNumber,
			EpisodeNumber: e.EpisodeNumber,
			HasFile:       e.EpisodeFileID != 0,
		}
		if info.HasFile {
			var files []seriesFile
			if err := a.requestCtxOK(ctx, http.MethodGet, fmt.Sprintf("api/v3/episodefile?seriesId=%d", seriesId), nil, &files); err != nil {
				return NextEpisodeInfo{}, false, err
			}
			for _, f := range files {
				if f.Id == e.EpisodeFileID {
					info.FileId = f.Id
					info.Path = f.Path
					info.Size = f.Size
					break
				}
			}
		}
		return info, true, nil
	}
	return NextEpisodeInfo{}, false, nil
}

// SearchEpisode triggers a targeted Sonarr search for one specific episode
// (the EpisodeSearch command), unlike SearchMissing's season-wide
// SeasonSearch. Used to proactively grab a not-yet-downloaded next episode
// ahead of playback reaching it (see pkg/manager.Precache).
func (a *Arr) SearchEpisode(ctx context.Context, episodeId int) error {
	if a.Type != Sonarr {
		return fmt.Errorf("SearchEpisode is only supported for Sonarr")
	}
	payload := struct {
		Name       string `json:"name"`
		EpisodeIds []int  `json:"episodeIds"`
	}{Name: "EpisodeSearch", EpisodeIds: []int{episodeId}}
	resp, err := a.RequestCtx(ctx, http.MethodPost, "api/v3/command", payload, nil)
	if err != nil {
		return fmt.Errorf("failed to search episode: %w", err)
	}
	if resp.StatusCode >= 300 || resp.StatusCode < 200 {
		return fmt.Errorf("failed to search episode. Status Code: %s", resp.Status)
	}
	return nil
}

func (a *Arr) SearchMissing(ctx context.Context, files []ContentFile) error {
	if len(files) == 0 {
		return nil
	}
	return a.batchSearchMissing(ctx, files)
}

func (a *Arr) batchSearchMissing(ctx context.Context, files []ContentFile) error {
	if len(files) == 0 {
		return nil
	}
	BatchSize := 50
	if len(files) > BatchSize {
		for i := 0; i < len(files); i += BatchSize {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			end := min(i+BatchSize, len(files))
			if err := a.searchMissing(ctx, files[i:end]); err != nil {
				continue
			}
		}
		return nil
	}
	return a.searchMissing(ctx, files)
}

func (a *Arr) searchMissing(ctx context.Context, files []ContentFile) error {
	switch a.Type {
	case Sonarr:
		return a.searchSonarr(ctx, files)
	case Radarr:
		return a.searchRadarr(ctx, files)
	default:
		return fmt.Errorf("unknown arr type: %s", a.Type)
	}
}

func (a *Arr) DeleteFiles(ctx context.Context, files []ContentFile) error {
	if len(files) == 0 {
		return nil
	}
	BatchSize := 50
	if len(files) > BatchSize {
		for i := 0; i < len(files); i += BatchSize {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			end := min(i+BatchSize, len(files))
			if err := a.batchDeleteFiles(ctx, files[i:end]); err != nil {
				continue
			}
		}
		return nil
	}
	return a.batchDeleteFiles(ctx, files)
}

func (a *Arr) batchDeleteFiles(ctx context.Context, files []ContentFile) error {
	defer func() {
		for _, f := range files {
			f.Delete()
		}
	}()

	// Dedup FileIds: duplicates across BrokenFiles trip Sonarr's
	// BasicRepository.Get strict count check ("Expected query to return N rows
	// but returned M") and fail the whole batch.
	seen := make(map[int]struct{}, len(files))
	ids := make([]int, 0, len(files))
	for _, f := range files {
		if f.FileId == 0 {
			continue
		}
		if _, dup := seen[f.FileId]; dup {
			continue
		}
		seen[f.FileId] = struct{}{}
		ids = append(ids, f.FileId)
	}
	if len(ids) == 0 {
		return nil
	}

	var payload any
	switch a.Type {
	case Sonarr:
		payload = struct {
			EpisodeFileIds []int `json:"episodeFileIds"`
		}{EpisodeFileIds: ids}
		if err := a.requestCtxOK(ctx, http.MethodDelete, "api/v3/episodefile/bulk", payload, nil); err != nil {
			// The bulk endpoint fails the WHOLE batch if any single id no longer
			// exists (Sonarr's strict row-count check 500s). A stale id is
			// common after a prior repair cycle replaced the file. Fall back to
			// deleting each id individually, treating not-found as success — the
			// goal (row gone) is already met for those.
			return a.deleteFilesIndividually(ctx, "api/v3/episodefile", ids)
		}
	case Radarr:
		payload = struct {
			MovieFileIds []int `json:"movieFileIds"`
		}{MovieFileIds: ids}
		if err := a.requestCtxOK(ctx, http.MethodDelete, "api/v3/moviefile/bulk", payload, nil); err != nil {
			return a.deleteFilesIndividually(ctx, "api/v3/moviefile", ids)
		}
	default:
		return fmt.Errorf("unknown arr type: %s", a.Type)
	}
	return nil
}

// deleteFilesIndividually deletes each file id with a single DELETE call,
// treating a 404 (already gone) as success. This is the fallback when the bulk
// delete fails because one or more ids are stale: per-id deletes don't trip the
// bulk endpoint's all-or-nothing row-count check, so the ids that DO still
// exist get cleared instead of the whole batch failing. Returns an error only
// if a delete fails for a reason other than not-found.
func (a *Arr) deleteFilesIndividually(ctx context.Context, basePath string, ids []int) error {
	var firstErr error
	for _, id := range ids {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		resp, err := a.RequestCtx(ctx, http.MethodDelete, fmt.Sprintf("%s/%d", basePath, id), nil, nil)
		if resp != nil {
			request.DrainAndClose(resp.Body)
		}
		if err != nil {
			// Transport/retry give-up. If the resource is already gone that's
			// success; otherwise remember the first real error but keep going so
			// the remaining (valid) ids still get deleted.
			if resp != nil && resp.StatusCode == http.StatusNotFound {
				continue
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if resp != nil && resp.StatusCode != http.StatusNotFound &&
			(resp.StatusCode < 200 || resp.StatusCode >= 300) {
			if firstErr == nil {
				firstErr = fmt.Errorf("delete %s/%d: status %d", basePath, id, resp.StatusCode)
			}
		}
	}
	return firstErr
}
