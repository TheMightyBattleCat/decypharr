package arr

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	gourl "net/url"
	"time"

	"github.com/sirrobot01/decypharr/internal/request"
)

type ImportResponseSchema struct {
	Path         string `json:"path"`
	RelativePath string `json:"relativePath"`
	FolderName   string `json:"folderName"`
	Name         string `json:"name"`
	Size         int    `json:"size"`
	Series       struct {
		Title     string `json:"title"`
		SortTitle string `json:"sortTitle"`
		Status    string `json:"status"`
		Ended     bool   `json:"ended"`
		Overview  string `json:"overview"`
		Network   string `json:"network"`
		AirTime   string `json:"airTime"`
		Images    []struct {
			CoverType string `json:"coverType"`
			RemoteUrl string `json:"remoteUrl"`
		} `json:"images"`
		OriginalLanguage struct {
			Id   int    `json:"id"`
			Name string `json:"name"`
		} `json:"originalLanguage"`
		Seasons []struct {
			SeasonNumber int  `json:"seasonNumber"`
			Monitored    bool `json:"monitored"`
		} `json:"seasons"`
		Year              int       `json:"year"`
		Path              string    `json:"path"`
		QualityProfileId  int       `json:"qualityProfileId"`
		SeasonFolder      bool      `json:"seasonFolder"`
		Monitored         bool      `json:"monitored"`
		MonitorNewItems   string    `json:"monitorNewItems"`
		UseSceneNumbering bool      `json:"useSceneNumbering"`
		Runtime           int       `json:"runtime"`
		TvdbId            int       `json:"tvdbId"`
		TvRageId          int       `json:"tvRageId"`
		TvMazeId          int       `json:"tvMazeId"`
		TmdbId            int       `json:"tmdbId"`
		FirstAired        time.Time `json:"firstAired"`
		LastAired         time.Time `json:"lastAired"`
		SeriesType        string    `json:"seriesType"`
		CleanTitle        string    `json:"cleanTitle"`
		ImdbId            string    `json:"imdbId"`
		TitleSlug         string    `json:"titleSlug"`
		Certification     string    `json:"certification"`
		Genres            []string  `json:"genres"`
		Tags              []any     `json:"tags"`
		Added             time.Time `json:"added"`
		Ratings           struct {
			Votes int     `json:"votes"`
			Value float64 `json:"value"`
		} `json:"ratings"`
		LanguageProfileId int `json:"languageProfileId"`
		Id                int `json:"id"`
	} `json:"series"`
	Movie struct {
		Id int `json:"id"`
	} `json:"movie"`
	SeasonNumber int `json:"seasonNumber"`
	Episodes     []struct {
		SeriesId                 int       `json:"seriesId"`
		TvdbId                   int       `json:"tvdbId"`
		EpisodeFileId            int       `json:"episodeFileId"`
		SeasonNumber             int       `json:"seasonNumber"`
		EpisodeNumber            int       `json:"episodeNumber"`
		Title                    string    `json:"title"`
		AirDate                  string    `json:"airDate"`
		AirDateUtc               time.Time `json:"airDateUtc"`
		Runtime                  int       `json:"runtime"`
		Overview                 string    `json:"overview"`
		HasFile                  bool      `json:"hasFile"`
		Monitored                bool      `json:"monitored"`
		AbsoluteEpisodeNumber    int       `json:"absoluteEpisodeNumber"`
		UnverifiedSceneNumbering bool      `json:"unverifiedSceneNumbering"`
		Id                       int       `json:"id"`
		FinaleType               string    `json:"finaleType,omitempty"`
	} `json:"episodes"`
	ReleaseGroup string          `json:"releaseGroup"`
	Quality      json.RawMessage `json:"quality"`
	Languages    []struct {
		Id   int    `json:"id"`
		Name string `json:"name"`
	} `json:"languages"`
	QualityWeight     int    `json:"qualityWeight"`
	CustomFormats     []any  `json:"customFormats"`
	CustomFormatScore int    `json:"customFormatScore"`
	IndexerFlags      int    `json:"indexerFlags"`
	ReleaseType       string `json:"releaseType"`
	Rejections        []struct {
		Reason string `json:"reason"`
		Type   string `json:"type"`
	} `json:"rejections"`
	Id int `json:"id"`
}

type ManualImportRequestFile struct {
	DownloadId   string          `json:"downloadId"`
	FolderName   string          `json:"folderName"`
	Path         string          `json:"path"`
	MovieId      int             `json:"movieId,omitzero"`
	SeriesId     int             `json:"seriesId,omitzero"`
	SeasonNumber int             `json:"seasonNumber,omitzero"`
	EpisodeIds   []int           `json:"episodeIds,omitempty"`
	Quality      json.RawMessage `json:"quality"`
	Languages    []struct {
		Id   int    `json:"id"`
		Name string `json:"name"`
	} `json:"languages"`
	ReleaseGroup      string `json:"releaseGroup"`
	CustomFormats     []any  `json:"customFormats"`
	CustomFormatScore int    `json:"customFormatScore"`
	IndexerFlags      int    `json:"indexerFlags"`
	ReleaseType       string `json:"releaseType,omitempty"`
	Rejections        []struct {
		Reason string `json:"reason"`
		Type   string `json:"type"`
	} `json:"rejections"`
}

type ManualImportRequestSchema struct {
	Name       string                    `json:"name"`
	Files      []ManualImportRequestFile `json:"files"`
	ImportMode string                    `json:"importMode"`
}

func (a *Arr) Import(downloadID string) (io.ReadCloser, error) {
	query := gourl.Values{}
	query.Add("downloadId", downloadID)
	url := "api/v3/manualimport" + "?" + query.Encode()
	var data []ImportResponseSchema
	ctx, cancel := context.WithTimeout(context.Background(), manualImportScanTimeout)
	defer cancel()
	err := a.requestOK(ctx, getImportClient(a.TLSSkipVerify), http.MethodGet, url, nil, &data)
	if err != nil {
		return nil, fmt.Errorf("failed to import: %w", err)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("manual import: no files found for download %q", downloadID)
	}
	var files []ManualImportRequestFile
	for _, d := range data {
		if a.Type == Radarr && d.Movie.Id <= 0 {
			return nil, fmt.Errorf("manual import: no movie matched for %q", d.Path)
		}
		if len(d.Quality) == 0 || string(d.Quality) == "null" {
			return nil, fmt.Errorf("manual import: no quality returned for %q", d.Path)
		}
		var episodesIds []int
		for _, e := range d.Episodes {
			episodesIds = append(episodesIds, e.Id)
		}
		file := ManualImportRequestFile{
			DownloadId:        downloadID,
			Path:              d.Path,
			FolderName:        d.FolderName,
			MovieId:           d.Movie.Id,
			SeriesId:          d.Series.Id,
			SeasonNumber:      d.SeasonNumber,
			EpisodeIds:        episodesIds,
			Quality:           d.Quality,
			Languages:         d.Languages,
			ReleaseGroup:      d.ReleaseGroup,
			CustomFormats:     d.CustomFormats,
			CustomFormatScore: d.CustomFormatScore,
			IndexerFlags:      d.IndexerFlags,
			ReleaseType:       d.ReleaseType,
			Rejections:        d.Rejections,
		}
		files = append(files, file)
	}

	command := ManualImportRequestSchema{
		Name:       "ManualImport",
		Files:      files,
		ImportMode: "copy",
	}

	url = "api/v3/command"
	resp, err := a.Request(http.MethodPost, url, command, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to import: %w", err)
	}
	if err := statusErrorFrom(resp); err != nil {
		request.DrainAndClose(resp.Body)
		return nil, fmt.Errorf("failed to import: %w", err)
	}
	return resp.Body, nil
}
