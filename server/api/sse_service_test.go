package api

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/usememos/memos/internal/profile"
	apipb "github.com/usememos/memos/proto/gen/api"
	storepb "github.com/usememos/memos/proto/gen/store"
	"github.com/usememos/memos/server/auth"
	"github.com/usememos/memos/store"
	teststore "github.com/usememos/memos/store/test"
)

// newIntegrationService builds a minimal APIService backed by an in-memory
// SQLite database.  The store is closed automatically via t.Cleanup.
func newIntegrationService(t *testing.T) *APIService {
	t.Helper()
	ctx := context.Background()
	st := teststore.NewTestingStore(ctx, t)
	t.Cleanup(func() { st.Close() })
	p := &profile.Profile{Demo: true, Data: t.TempDir(), Driver: "sqlite", DSN: ":memory:"}
	return NewAPIService("test-secret", p, st)
}

// userCtx returns a context that authenticates as the given user.
func userCtx(ctx context.Context, userID int32) context.Context {
	return context.WithValue(ctx, auth.UserIDContextKey, userID)
}

// collectEventsFor reads events from ch for the given duration and returns them.
func collectEventsFor(ch <-chan []byte, d time.Duration) []string {
	var out []string
	deadline := time.After(d)
	for {
		select {
		case data := <-ch:
			out = append(out, string(data))
		case <-deadline:
			return out
		}
	}
}

// frameContains checks if an SSE frame contains the given substring.
func frameContains(t *testing.T, frame []byte, substr string) bool {
	t.Helper()
	return strings.Contains(string(frame), substr)
}

func requireMemoChanged(t *testing.T, ch <-chan []byte) {
	t.Helper()
	frame := mustReceive(t, ch, time.Second)
	require.True(t, frameContains(t, frame, `"type":"memo.changed"`), "expected memo.changed event, got: %s", frame)
}

func requireSpaceChanged(t *testing.T, ch <-chan []byte) {
	t.Helper()
	frame := mustReceive(t, ch, time.Second)
	require.True(t, frameContains(t, frame, `"type":"space.changed"`), "expected space.changed event, got: %s", frame)
}

func requireNoMemoChanged(t *testing.T, ch <-chan []byte) {
	t.Helper()
	select {
	case event := <-ch:
		require.Failf(t, "unexpected SSE event", "received %q", event)
	default:
	}
}

func TestAttachmentMutationsPublishMemoChangedOnlyWhenBound(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner := createSpaceTestUser(ctx, t, svc, "sse-attachment-owner", store.RoleUser)
	ownerCtx := userCtx(ctx, owner.ID)
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "attachment event memo", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)
	createAttachment := func(filename string, memoName *string) *apipb.Attachment {
		t.Helper()
		attachment, err := svc.CreateAttachment(ownerCtx, &apipb.CreateAttachmentRequest{Attachment: &apipb.Attachment{
			Filename: filename,
			Type:     "text/plain",
			Content:  []byte(filename),
			Memo:     memoName,
		}})
		require.NoError(t, err)
		return attachment
	}

	unbound := createAttachment("sse-unbound.txt", nil)
	requireNoMemoChanged(t, client.events)
	_, err = svc.UpdateAttachment(ownerCtx, &apipb.UpdateAttachmentRequest{
		Attachment: &apipb.Attachment{Name: unbound.Name, Filename: "sse-unbound-renamed.txt"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"filename"}},
	})
	require.NoError(t, err)
	requireNoMemoChanged(t, client.events)
	_, err = svc.DeleteAttachment(ownerCtx, &apipb.DeleteAttachmentRequest{Name: unbound.Name})
	require.NoError(t, err)
	requireNoMemoChanged(t, client.events)

	bound := createAttachment("sse-bound.txt", &memo.Name)
	requireMemoChanged(t, client.events)
	_, err = svc.UpdateAttachment(ownerCtx, &apipb.UpdateAttachmentRequest{
		Attachment: &apipb.Attachment{Name: bound.Name, Filename: "sse-bound-renamed.txt"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"filename"}},
	})
	require.NoError(t, err)
	requireMemoChanged(t, client.events)
	_, err = svc.DeleteAttachment(ownerCtx, &apipb.DeleteAttachmentRequest{Name: bound.Name})
	require.NoError(t, err)
	requireMemoChanged(t, client.events)

	firstUnbound := createAttachment("sse-batch-unbound-first.txt", nil)
	secondUnbound := createAttachment("sse-batch-unbound-second.txt", nil)
	requireNoMemoChanged(t, client.events)
	_, err = svc.BatchDeleteAttachments(ownerCtx, &apipb.BatchDeleteAttachmentsRequest{
		Names: []string{firstUnbound.Name, secondUnbound.Name},
	})
	require.NoError(t, err)
	requireNoMemoChanged(t, client.events)

	mixedUnbound := createAttachment("sse-batch-mixed-unbound.txt", nil)
	mixedBound := createAttachment("sse-batch-mixed-bound.txt", &memo.Name)
	requireMemoChanged(t, client.events)
	_, err = svc.BatchDeleteAttachments(ownerCtx, &apipb.BatchDeleteAttachmentsRequest{
		Names: []string{mixedUnbound.Name, mixedBound.Name},
	})
	require.NoError(t, err)
	requireMemoChanged(t, client.events)
}

func TestUpdateAttachmentPublishesAfterCommittedAccessChange(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner := createSpaceTestUser(ctx, t, svc, "sse-attachment-access-owner", store.RoleUser)
	ownerCtx := userCtx(ctx, owner.ID)
	space, err := svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "sse-attachment-access-space",
		Space:   &apipb.Space{Title: "Attachment access space"},
	})
	require.NoError(t, err)
	spaceName := space.Name
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{Memo: &apipb.Memo{
		Content:    "attachment access changed during update",
		Visibility: apipb.Visibility_SPACE,
		Space:      &spaceName,
	}})
	require.NoError(t, err)
	attachment, err := svc.CreateAttachment(ownerCtx, &apipb.CreateAttachmentRequest{Attachment: &apipb.Attachment{
		Filename: "before.txt",
		Type:     "text/plain",
		Content:  []byte("attachment"),
		Memo:     &memo.Name,
	}})
	require.NoError(t, err)
	attachmentUID, err := ExtractAttachmentUIDFromName(attachment.Name)
	require.NoError(t, err)
	storedAttachment, err := svc.Store.GetAttachment(ctx, &store.FindAttachment{UID: &attachmentUID})
	require.NoError(t, err)
	require.NotNil(t, storedAttachment)

	// Authorization is checked before the attachment update. Simulate membership
	// changing in the same transaction so the committed response can no longer be
	// built through the read-authorized GetAttachment service method.
	trigger := fmt.Sprintf(`
		CREATE TRIGGER revoke_attachment_owner_membership
		AFTER UPDATE OF filename ON attachment
		WHEN NEW.id = %d
		BEGIN
			DELETE FROM space_member WHERE user_id = %d;
		END`, storedAttachment.ID, owner.ID)
	_, err = svc.Store.GetDriver().GetDB().ExecContext(ctx, trigger)
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)
	updated, err := svc.UpdateAttachment(ownerCtx, &apipb.UpdateAttachmentRequest{
		Attachment: &apipb.Attachment{Name: attachment.Name, Filename: "after.txt"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"filename"}},
	})
	require.NoError(t, err)
	require.Equal(t, "after.txt", updated.Filename)
	requireMemoChanged(t, client.events)
	requireNoMemoChanged(t, client.events)

	_, err = svc.GetAttachment(ownerCtx, &apipb.GetAttachmentRequest{Name: attachment.Name})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "the authorized read would fail after the committed membership change")
}

func TestDeleteAttachmentPublishesBeforeStorageCleanupFailure(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner := createSpaceTestUser(ctx, t, svc, "sse-attachment-cleanup-owner", store.RoleUser)
	ownerCtx := userCtx(ctx, owner.ID)
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "attachment cleanup failure", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)
	attachment, err := svc.CreateAttachment(ownerCtx, &apipb.CreateAttachmentRequest{Attachment: &apipb.Attachment{
		Filename: "cleanup.txt",
		Type:     "text/plain",
		Content:  []byte("attachment"),
		Memo:     &memo.Name,
	}})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)
	_, err = svc.DeleteAttachment(store.WithDeleteAttachmentStorageFailpoint(ownerCtx), &apipb.DeleteAttachmentRequest{Name: attachment.Name})
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "attachments were deleted but storage cleanup failed")
	requireMemoChanged(t, client.events)
	requireNoMemoChanged(t, client.events)

	attachmentUID, err := ExtractAttachmentUIDFromName(attachment.Name)
	require.NoError(t, err)
	storedAttachment, err := svc.Store.GetAttachment(ctx, &store.FindAttachment{UID: &attachmentUID})
	require.NoError(t, err)
	require.Nil(t, storedAttachment, "the database deletion must remain committed")
}

func TestSpaceMutationsPublishSpaceChanged(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner := createSpaceTestUser(ctx, t, svc, "sse-space-owner", store.RoleAdmin)
	member := createSpaceTestUser(ctx, t, svc, "sse-space-member", store.RoleUser)
	ownerCtx := userCtx(ctx, owner.ID)
	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	space, err := svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "sse-space",
		Space:   &apipb.Space{Title: "SSE Space"},
	})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)

	space.Title = "Renamed SSE Space"
	_, err = svc.UpdateSpace(ownerCtx, &apipb.UpdateSpaceRequest{
		Space:      space,
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title"}},
	})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)

	invitation, err := svc.CreateSpaceInvitation(ownerCtx, &apipb.CreateSpaceInvitationRequest{
		Parent:          space.Name,
		SpaceInvitation: &apipb.SpaceInvitation{Invitee: BuildUserName(member.Username), Role: apipb.SpaceMember_USER},
	})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)
	membership, err := svc.AcceptSpaceInvitation(userCtx(ctx, member.ID), &apipb.AcceptSpaceInvitationRequest{Name: invitation.Name})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)

	membership.Role = apipb.SpaceMember_ADMIN
	_, err = svc.UpdateSpaceMember(ownerCtx, &apipb.UpdateSpaceMemberRequest{
		SpaceMember: membership,
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"role"}},
	})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)

	_, err = svc.DeleteSpaceMember(ownerCtx, &apipb.DeleteSpaceMemberRequest{Name: membership.Name})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)

	_, err = svc.DeleteSpace(ownerCtx, &apipb.DeleteSpaceRequest{Name: space.Name})
	require.NoError(t, err)
	requireSpaceChanged(t, client.events)
}

func TestUpdateMemoSSEBroadcastsToAllSubscribers(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "audience-owner", Role: store.RoleAdmin, Email: "audience-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "public before update", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	ownerClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(ownerClient)
	otherClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(otherClient)

	_, err = svc.UpdateMemo(ownerCtx, &apipb.UpdateMemoRequest{
		Memo:       &apipb.Memo{Name: memo.Name, Visibility: apipb.Visibility_PRIVATE},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"visibility"}},
	})
	require.NoError(t, err)
	requireMemoChanged(t, ownerClient.events)
	requireMemoChanged(t, otherClient.events)

	_, err = svc.UpdateMemo(ownerCtx, &apipb.UpdateMemoRequest{
		Memo:       &apipb.Memo{Name: memo.Name, Content: "private after update"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"content"}},
	})
	require.NoError(t, err)
	requireMemoChanged(t, ownerClient.events)
	requireMemoChanged(t, otherClient.events)
}

func TestMoveSpaceAudienceMemoSSEBroadcastsWithoutAudienceCalculation(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner := createSpaceTestUser(ctx, t, svc, "move-audience-owner", store.RoleAdmin)
	sourceMember := createSpaceTestUser(ctx, t, svc, "move-source-member", store.RoleUser)
	targetMember := createSpaceTestUser(ctx, t, svc, "move-target-member", store.RoleUser)
	ownerCtx := userCtx(ctx, owner.ID)

	source, err := svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "move-source-space",
		Space:   &apipb.Space{Title: "Source"},
	})
	require.NoError(t, err)
	target, err := svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "move-target-space",
		Space:   &apipb.Space{Title: "Target"},
	})
	require.NoError(t, err)
	inviteAndAcceptSpaceTestUser(ctx, t, svc, owner, sourceMember, source, apipb.SpaceMember_USER)
	inviteAndAcceptSpaceTestUser(ctx, t, svc, owner, targetMember, target, apipb.SpaceMember_USER)

	sourceName := source.Name
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{Memo: &apipb.Memo{
		Content:    "move between spaces",
		Visibility: apipb.Visibility_SPACE,
		Space:      &sourceName,
	}})
	require.NoError(t, err)
	sourceClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(sourceClient)
	targetClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(targetClient)
	outsiderClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(outsiderClient)

	targetName := target.Name
	_, err = svc.UpdateMemo(ownerCtx, &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:       memo.Name,
			Visibility: apipb.Visibility_SPACE,
			Space:      &targetName,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"space", "visibility"}},
	})
	require.NoError(t, err)
	requireMemoChanged(t, sourceClient.events)
	requireMemoChanged(t, targetClient.events)
	requireMemoChanged(t, outsiderClient.events)

	_, err = svc.UpdateMemo(ownerCtx, &apipb.UpdateMemoRequest{
		Memo:       &apipb.Memo{Name: memo.Name, Content: "target only now"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"content"}},
	})
	require.NoError(t, err)
	requireMemoChanged(t, sourceClient.events)
	requireMemoChanged(t, targetClient.events)
	requireMemoChanged(t, outsiderClient.events)
}

// ---- Comment creation double-broadcast fix ----

func TestCreateComment_NoDuplicateSSEBroadcast(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	// Create an admin so the store is initialised, then a regular commenter.
	author, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "author", Role: store.RoleAdmin, Email: "author@example.com",
	})
	require.NoError(t, err)
	commenter, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "commenter", Role: store.RoleUser, Email: "commenter@example.com",
	})
	require.NoError(t, err)

	authorCtx := userCtx(ctx, author.ID)
	commenterCtx := userCtx(ctx, commenter.ID)

	// Create a public memo so the commenter can react.
	parent, err := svc.CreateMemo(authorCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "parent memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	// Subscribe after the parent memo is created so its change event does not
	// pollute the assertion window.
	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	// Comment creation is one mutation and emits one invalidation event.
	_, err = svc.CreateMemo(commenterCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Parent: new(parent.Name), Content: "a comment", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	// Give the synchronous broadcast a moment to land in the buffer, then
	// collect everything that arrived.
	events := collectEventsFor(client.events, 150*time.Millisecond)

	require.Len(t, events, 1, "expected exactly one SSE event for a comment creation, got: %v", events)
	assert.Contains(t, events[0], `"type":"memo.changed"`)
}

func TestCreateComment_SSEBroadcastContainsNoSubject(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	author, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "comment-context-author", Role: store.RoleAdmin, Email: "comment-context-author@example.com",
	})
	require.NoError(t, err)
	commenter, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "private-comment-author", Role: store.RoleUser, Email: "private-comment-author@example.com",
	})
	require.NoError(t, err)

	parent, err := svc.CreateMemo(userCtx(ctx, author.ID), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "public context", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	authorClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(authorClient)
	commenterClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(commenterClient)

	_, err = svc.CreateMemo(userCtx(ctx, commenter.ID), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Parent:     new(parent.Name),
			Content:    "private reply",
			Visibility: apipb.Visibility_PRIVATE,
		},
	})
	require.NoError(t, err)
	requireMemoChanged(t, commenterClient.events)
	requireMemoChanged(t, authorClient.events)
}

func TestCreateMemoWithAttachment_NoDuplicateUpdatedSSEBroadcast(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	user, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "user", Role: store.RoleAdmin, Email: "user@example.com",
	})
	require.NoError(t, err)
	uctx := userCtx(ctx, user.ID)

	attachment, err := svc.CreateAttachment(uctx, &apipb.CreateAttachmentRequest{
		Attachment: &apipb.Attachment{
			Filename: "test.txt",
			Size:     5,
			Type:     "text/plain",
			Content:  []byte("hello"),
		},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	_, err = svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "memo with initial attachment",
			Visibility: apipb.Visibility_PUBLIC,
			Attachments: []*apipb.Attachment{
				{Name: attachment.Name},
			},
		},
	})
	require.NoError(t, err)

	events := collectEventsFor(client.events, 150*time.Millisecond)

	require.Len(t, events, 1, "expected exactly one SSE event for memo creation with attachment, got: %v", events)
	assert.Contains(t, events[0], `"type":"memo.changed"`)
}

func TestUpsertMemoReactionPublishesMemoChanged(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	user, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "user", Role: store.RoleAdmin, Email: "user@example.com",
	})
	require.NoError(t, err)
	uctx := userCtx(ctx, user.ID)

	memo, err := svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "reacted memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	_, err = svc.UpsertMemoReaction(uctx, &apipb.UpsertMemoReactionRequest{
		Parent: memo.Name,
		Reaction: &apipb.Reaction{
			ReactionType: "👍",
		},
	})
	require.NoError(t, err)

	requireMemoChanged(t, client.events)
	mustNotReceive(t, client.events, 100*time.Millisecond)
}

func TestDeleteMemoReactionPublishesMemoChanged(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	user, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "user", Role: store.RoleAdmin, Email: "user@example.com",
	})
	require.NoError(t, err)
	uctx := userCtx(ctx, user.ID)

	memo, err := svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "reacted memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	reaction, err := svc.UpsertMemoReaction(uctx, &apipb.UpsertMemoReactionRequest{
		Parent: memo.Name,
		Reaction: &apipb.Reaction{
			ReactionType: "❤️",
		},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	_, err = svc.DeleteMemoReaction(uctx, &apipb.DeleteMemoReactionRequest{
		Name: reaction.Name,
	})
	require.NoError(t, err)

	requireMemoChanged(t, client.events)
	mustNotReceive(t, client.events, 100*time.Millisecond)
}

func TestDeleteMemo_DeletesCommentSubtreeOnly(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	rootAuthor, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "delete-root-author", Role: store.RoleAdmin, Email: "delete-root-author@example.com",
	})
	require.NoError(t, err)
	commentAuthor, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "delete-comment-author", Role: store.RoleUser, Email: "delete-comment-author@example.com",
	})
	require.NoError(t, err)
	replyAuthor, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "delete-reply-author", Role: store.RoleUser, Email: "delete-reply-author@example.com",
	})
	require.NoError(t, err)

	root, err := svc.CreateMemo(userCtx(ctx, rootAuthor.ID), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "context memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	comment, err := svc.CreateMemo(userCtx(ctx, commentAuthor.ID), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Parent: new(root.Name), Content: "branch", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	reply, err := svc.CreateMemo(userCtx(ctx, replyAuthor.ID), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Parent: new(comment.Name), Content: "nested reply"},
	})
	require.NoError(t, err)

	replyClient := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(replyClient)
	_, err = svc.DeleteMemo(userCtx(ctx, commentAuthor.ID), &apipb.DeleteMemoRequest{Name: comment.Name})
	require.NoError(t, err)
	requireMemoChanged(t, replyClient.events)

	commentUID, err := ExtractMemoUIDFromName(comment.Name)
	require.NoError(t, err)
	storedComment, err := svc.Store.GetMemo(ctx, &store.FindMemo{UID: &commentUID})
	require.NoError(t, err)
	require.Nil(t, storedComment)
	replyUID, err := ExtractMemoUIDFromName(reply.Name)
	require.NoError(t, err)
	storedReply, err := svc.Store.GetMemo(ctx, &store.FindMemo{UID: &replyUID})
	require.NoError(t, err)
	require.Nil(t, storedReply, "deleting a comment must also delete its replies")
	rootUID, err := ExtractMemoUIDFromName(root.Name)
	require.NoError(t, err)
	storedRoot, err := svc.Store.GetMemo(ctx, &store.FindMemo{UID: &rootUID})
	require.NoError(t, err)
	require.NotNil(t, storedRoot)
}

func TestDeleteMemoCleansAttachmentStorage(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "delete-cleanup-owner", Role: store.RoleAdmin, Email: "delete-cleanup-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)
	memo, err := svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "attachment cleanup", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)
	memoUID, err := ExtractMemoUIDFromName(memo.Name)
	require.NoError(t, err)
	storedMemo, err := svc.Store.GetMemo(ctx, &store.FindMemo{UID: &memoUID})
	require.NoError(t, err)
	require.NotNil(t, storedMemo)
	attachmentPath := filepath.Join(t.TempDir(), "sse-delete-cleanup.txt")
	require.NoError(t, os.WriteFile(attachmentPath, []byte("cleanup"), 0o600))
	attachment, err := svc.Store.CreateAttachment(ctx, &store.Attachment{
		UID:         "sse-delete-cleanup",
		CreatorID:   owner.ID,
		Filename:    "cleanup.txt",
		Type:        "text/plain",
		Size:        7,
		Blob:        []byte("cleanup"),
		StorageType: storepb.AttachmentStorageType_LOCAL,
		Reference:   attachmentPath,
		MemoID:      &storedMemo.ID,
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)
	_, err = svc.DeleteMemo(ownerCtx, &apipb.DeleteMemoRequest{Name: memo.Name})
	require.NoError(t, err, "committed deletion must not be reported as a failure")
	requireMemoChanged(t, client.events)

	deletedMemo, err := svc.Store.GetMemo(ctx, &store.FindMemo{UID: &memoUID})
	require.NoError(t, err)
	require.Nil(t, deletedMemo)
	deletedAttachment, err := svc.Store.GetAttachment(ctx, &store.FindAttachment{ID: &attachment.ID})
	require.NoError(t, err)
	require.Nil(t, deletedAttachment)
	_, err = os.Stat(attachmentPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestSetMemoAttachmentsPublishesMemoChanged(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	user, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "user", Role: store.RoleAdmin, Email: "user@example.com",
	})
	require.NoError(t, err)
	uctx := userCtx(ctx, user.ID)

	memo, err := svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo with attachments", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	attachment, err := svc.CreateAttachment(uctx, &apipb.CreateAttachmentRequest{
		Attachment: &apipb.Attachment{
			Filename: "test.txt",
			Size:     5,
			Type:     "text/plain",
			Content:  []byte("hello"),
		},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	_, err = svc.SetMemoAttachments(uctx, &apipb.SetMemoAttachmentsRequest{
		Name: memo.Name,
		Attachments: []*apipb.Attachment{
			{Name: attachment.Name},
		},
	})
	require.NoError(t, err)

	requireMemoChanged(t, client.events)
	mustNotReceive(t, client.events, 100*time.Millisecond)
}

func TestSetMemoRelationsPublishesMemoChanged(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)

	user, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "user", Role: store.RoleAdmin, Email: "user@example.com",
	})
	require.NoError(t, err)
	uctx := userCtx(ctx, user.ID)

	memo1, err := svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo one", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	memo2, err := svc.CreateMemo(uctx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo two", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	client := svc.SSEHub.Subscribe()
	defer svc.SSEHub.Unsubscribe(client)

	_, err = svc.SetMemoRelations(uctx, &apipb.SetMemoRelationsRequest{
		Name: memo1.Name,
		Relations: []*apipb.MemoRelation{
			{
				RelatedMemo: &apipb.MemoRelation_MemoRef{Name: memo2.Name},
				Type:        apipb.MemoRelation_REFERENCE,
			},
		},
	})
	require.NoError(t, err)

	requireMemoChanged(t, client.events)
	mustNotReceive(t, client.events, 100*time.Millisecond)
}

// ---- SSE reconnection with Last-Event-ID ----

func TestSSEReconnection_ReplayMissedEvents(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "replay-owner", Role: store.RoleAdmin, Email: "replay-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)

	// Publish Memo, Space, Memo — three changes.
	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "replay-1",
		Memo:   &apipb.Memo{Content: "first memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err) // seq 1: memo.changed

	_, err = svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "replay-space",
		Space:   &apipb.Space{Title: "Replay Space"},
	})
	require.NoError(t, err) // seq 2: space.changed

	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "replay-2",
		Memo:   &apipb.Memo{Content: "second memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err) // seq 3: memo.changed

	// Simulate a client that last saw seq 1.
	history := svc.SSEHub.HistorySince(1)
	require.Len(t, history, 2, "should replay seq 2 and 3")
	require.Contains(t, string(history[0].frame), `"type":"space.changed"`)
	require.Contains(t, string(history[0].frame), `"seq":2`)
	require.Contains(t, string(history[1].frame), `"type":"memo.changed"`)
	require.Contains(t, string(history[1].frame), `"seq":3`)
}

func TestSSEReconnection_AlreadyCaughtUp(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "caughtup-owner", Role: store.RoleAdmin, Email: "caughtup-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)

	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "caughtup-memo",
		Memo:   &apipb.Memo{Content: "only memo", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err) // seq 1

	// Client last saw seq 1 — already caught up.
	history := svc.SSEHub.HistorySince(1)
	require.Nil(t, history, "should be nil when already at latest")

	// CaughtUpFrame should have the current sequence.
	frame := string(svc.SSEHub.CaughtUpFrame())
	require.Contains(t, frame, `"type":"server.caught-up"`)
}

func TestSSEReconnection_GapTooLarge(t *testing.T) {
	svc := newIntegrationService(t)

	// Publish many events to overflow the history buffer.
	for i := 0; i < sseHistoryCapacity+10; i++ {
		svc.SSEHub.publishMemoChanged()
	}

	// Client last saw seq 1 — gap exceeds capacity.
	history := svc.SSEHub.HistorySince(1)
	require.Empty(t, history, "should return empty when gap exceeds capacity")

	// ResetFrame should request full refresh.
	frame := string(svc.SSEHub.ResetFrame())
	require.Contains(t, frame, `"type":"server.reset"`)
}

func TestSSEReconnection_SequenceNumbersAreConsecutive(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "seq-owner", Role: store.RoleAdmin, Email: "seq-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)

	seqBefore := svc.SSEHub.CurrentSeq()

	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "seq-memo-1",
		Memo:   &apipb.Memo{Content: "seq memo 1", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	require.Equal(t, seqBefore+1, svc.SSEHub.CurrentSeq())

	seqBefore = svc.SSEHub.CurrentSeq()
	_, err = svc.CreateSpace(ownerCtx, &apipb.CreateSpaceRequest{
		SpaceId: "seq-space",
		Space:   &apipb.Space{Title: "Seq Space"},
	})
	require.NoError(t, err)
	require.Equal(t, seqBefore+1, svc.SSEHub.CurrentSeq())

	seqBefore = svc.SSEHub.CurrentSeq()
	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "seq-memo-2",
		Memo:   &apipb.Memo{Content: "seq memo 2", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	require.Equal(t, seqBefore+1, svc.SSEHub.CurrentSeq())

	// Total: 3 events published.
	require.Equal(t, uint64(3), svc.SSEHub.CurrentSeq())
}

func TestSSEReconnection_ServerResetIncludesSeq(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1

	frame := string(hub.ResetFrame())
	require.Contains(t, frame, `"type":"server.reset"`)
	require.Contains(t, frame, `"seq":1`)
	require.Contains(t, frame, "id: 1\n")
}

func TestSSEReconnection_CaughtUpIncludesSeq(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1

	frame := string(hub.CaughtUpFrame())
	require.Contains(t, frame, `"type":"server.caught-up"`)
	require.Contains(t, frame, `"seq":1`)
	require.Contains(t, frame, "id: 1\n")
}

func TestSSEReconnection_ReplayDoesNotDuplicate(t *testing.T) {
	ctx := context.Background()
	svc := newIntegrationService(t)
	owner, err := svc.Store.CreateUser(ctx, &store.User{
		Username: "nodup-owner", Role: store.RoleAdmin, Email: "nodup-owner@example.com",
	})
	require.NoError(t, err)
	ownerCtx := userCtx(ctx, owner.ID)

	// Publish 2 events.
	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "nodup-1",
		Memo:   &apipb.Memo{Content: "first", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	_, err = svc.CreateMemo(ownerCtx, &apipb.CreateMemoRequest{
		MemoId: "nodup-2",
		Memo:   &apipb.Memo{Content: "second", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	// Replay from seq 1: should get exactly 1 entry (seq 2).
	history := svc.SSEHub.HistorySince(1)
	require.Len(t, history, 1)
	require.Equal(t, uint64(2), history[0].seq)

	// Replay from seq 2: should be nil (already caught up).
	history = svc.SSEHub.HistorySince(2)
	require.Nil(t, history)
}
