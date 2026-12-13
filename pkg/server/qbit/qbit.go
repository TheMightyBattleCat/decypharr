package qbit

import (
	"slices"
	"sync"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

type QBit struct {
	downloadFolder          string
	alwaysRemoveTrackerURLS bool
	logger                  zerolog.Logger
	manager                 *manager.Manager

	// mu guards categories and Tags: requests add to them while others
	// list them. Read them through categoryList and tagList.
	mu         sync.RWMutex
	categories []string
	Tags       []string
}

func New(manager *manager.Manager) *QBit {
	cfg := config.Get()
	return &QBit{
		downloadFolder:          cfg.DownloadFolder,
		categories:              slices.Clone(cfg.Categories),
		alwaysRemoveTrackerURLS: cfg.AlwaysRmTrackerUrls,
		manager:                 manager,
		logger:                  logger.New("qbit"),
	}
}

// categoryList returns a copy of the known categories.
func (q *QBit) categoryList() []string {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return slices.Clone(q.categories)
}

// tagList returns a copy of the known tags (nil when there are none).
func (q *QBit) tagList() []string {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return slices.Clone(q.Tags)
}
