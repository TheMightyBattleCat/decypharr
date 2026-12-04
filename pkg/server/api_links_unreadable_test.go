package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

type unreadableLinksSvc struct{ backup.Service }

func (unreadableLinksSvc) LinksCheck(context.Context) (backup.LinksStatusResponse, error) {
	return backup.LinksStatusResponse{}, fmt.Errorf("%w: store is closed", backup.ErrDatabaseUnreadable)
}

func TestLinksCheckOverUnreadableDatabaseAnswers503(t *testing.T) {
	mgr := &manager.Manager{}
	mgr.SetBackup(unreadableLinksSvc{backup.NotImplemented()})
	s := &Server{logger: zerolog.Nop(), manager: mgr}
	rec := httptest.NewRecorder()
	s.handleLinksCheck(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code = %d, body %s", rec.Code, rec.Body.String())
	}
}
