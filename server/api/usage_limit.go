package api

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/usememos/memos/core/usagelimit"
	"github.com/usememos/memos/store"
)

// checkMemoQuota reserves a memo slot and returns a *Refusal when the user has
// reached the memo limit. The caller must Release the reservation after the
// memo row is persisted.
func (s *APIService) checkMemoQuota(ctx context.Context, userID int32) (*usagelimit.Reservation, error) {
	res, err := usagelimit.CheckMemoCreate(ctx, s.Store, s.UsageLimitTracker, userID)
	if err != nil {
		return nil, s.quotaError(ctx, userID, err)
	}
	return res, nil
}

// checkMemoContentQuota refuses content larger than the memo owner's limit.
func (s *APIService) checkMemoContentQuota(ctx context.Context, userID int32, content string) error {
	return s.quotaError(ctx, userID, usagelimit.CheckMemoContentSize(ctx, s.Store, userID, int64(len(content))))
}

// checkUploadQuota reserves storage bytes and returns a *Refusal when the
// upload would break the per-file or storage limit of the user. The caller
// must Release the reservation after the attachment row is persisted.
func (s *APIService) checkUploadQuota(ctx context.Context, userID int32, size int64) (*usagelimit.Reservation, error) {
	res, err := usagelimit.CheckUpload(ctx, s.Store, s.UsageLimitTracker, userID, size)
	if err != nil {
		return nil, s.quotaError(ctx, userID, err)
	}
	return res, nil
}

// checkReplaceQuota reserves the storage byte difference and returns a
// *Refusal when replacing a stored file of replacedSize bytes with one of size
// bytes breaks a limit of userID, the file's owner. The caller must Release the
// reservation after the attachment row is updated.
func (s *APIService) checkReplaceQuota(ctx context.Context, userID int32, size, replacedSize int64) (*usagelimit.Reservation, error) {
	res, err := usagelimit.CheckReplace(ctx, s.Store, s.UsageLimitTracker, userID, size, replacedSize)
	if err != nil {
		return nil, s.quotaError(ctx, userID, err)
	}
	return res, nil
}

// checkFileSizeQuota refuses a file of size bytes that is larger than the
// per-file limit of the user. It runs no count or sum query and makes no
// reservation.
func (s *APIService) checkFileSizeQuota(ctx context.Context, userID int32, size int64) error {
	return s.quotaError(ctx, userID, usagelimit.CheckFileSize(ctx, s.Store, userID, size))
}

// quotaError maps a usage limit check result to a service error, naming the
// user in a refusal. A failed check refuses the request: failing open would
// let a database problem switch the limits off.
func (s *APIService) quotaError(ctx context.Context, userID int32, err error) error {
	if err == nil {
		return nil
	}
	refusal := usagelimit.AsRefusal(err)
	if refusal == nil {
		return status.Errorf(codes.Internal, "failed to check usage limits: %v", err)
	}
	username := ""
	if user, userErr := s.Store.GetUser(ctx, &store.FindUser{ID: &userID}); userErr == nil && user != nil {
		username = user.Username
	}
	return newQuotaExceededError(username, refusal)
}
