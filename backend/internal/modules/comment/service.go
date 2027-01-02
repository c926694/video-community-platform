package comment

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

type Service struct {
	users     *user.Service
	videos    *video.Service
	likes     *like.Service
	store     *Store
	publisher *mq.Producer
	outbox    *outbox.Store
	ids       *snowflake.Generator
	logger    *slog.Logger
	wake      chan struct{}
}

func NewService(users *user.Service, videos *video.Service, likes *like.Service, store *Store, publisher *mq.Producer, ids *snowflake.Generator, logger *slog.Logger, socialOutbox *outbox.Store) *Service {
	return &Service{users: users, videos: videos, likes: likes, store: store, publisher: publisher, ids: ids, logger: logger, wake: make(chan struct{}, 1), outbox: socialOutbox}
}

func (s *Service) List(ctx context.Context, bvid string, viewer int64, hot bool, p pagination) (rootList, error) {
	video, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return rootList{}, err
	}
	roots, err := s.store.roots(ctx, video.ID, hot, p)
	if err != nil {
		return rootList{}, err
	}
	total, all, err := s.store.totals(ctx, video.ID)
	if err != nil {
		return rootList{}, err
	}
	ids := make([]int64, 0, len(roots))
	for _, root := range roots {
		ids = append(ids, root.ID)
	}
	previews, err := s.store.previews(ctx, ids)
	if err != nil {
		return rootList{}, err
	}
	// 根评论与预览共用作者资料和表态查询。
	group, err := s.assemble(ctx, append(roots, previews...), video.AuthorID, viewer)
	if err != nil {
		return rootList{}, err
	}
	byRoot := make(map[int64][]Item, len(roots))
	for _, reply := range previews {
		byRoot[reply.RootID] = append(byRoot[reply.RootID], group[reply.ID])
	}
	items := make([]Item, 0, len(roots))
	for _, root := range roots {
		item := group[root.ID]
		preview := byRoot[root.ID]
		if preview == nil {
			preview = []Item{}
		}
		item.RepliesPreview = &preview
		items = append(items, item)
	}
	return rootList{replyList: replyList{Items: items, Total: total, pagination: p}, TotalAll: all}, nil
}

func (s *Service) Replies(ctx context.Context, id, viewer int64, p pagination) (replyList, error) {
	root, err := s.store.active(ctx, id, false)
	if err != nil {
		return replyList{}, err
	}
	if root.RootID != 0 {
		return replyList{}, httptransport.ErrCommentNotFound
	}
	video, err := s.videos.CommentVideoByID(ctx, root.VideoID, false)
	if err != nil {
		return replyList{}, err
	}
	if !video.Published {
		return replyList{}, httptransport.ErrVideoNotFound
	}
	rows, total, err := s.store.replies(ctx, root.ID, p)
	if err != nil {
		return replyList{}, err
	}
	// 按查询顺序组装当前页子回复。
	group, err := s.assemble(ctx, rows, video.AuthorID, viewer)
	if err != nil {
		return replyList{}, err
	}
	items := make([]Item, 0, len(rows))
	for _, row := range rows {
		items = append(items, group[row.ID])
	}
	return replyList{Items: items, Total: total, pagination: p}, nil
}

func (s *Service) assemble(ctx context.Context, rows []row, up, viewer int64) (map[int64]Item, error) {
	ids := make([]int64, 0, len(rows))
	profiles := make([]int64, 0, len(rows))
	seen := make(map[int64]bool)
	for _, row := range rows {
		ids = append(ids, row.ID)
		for _, id := range []int64{row.UserID, row.ReplyToUserID} {
			if id != 0 && !seen[id] {
				seen[id] = true
				profiles = append(profiles, id)
			}
		}
	}
	users, err := s.users.PublicSummariesByIDs(ctx, profiles)
	if err != nil {
		return nil, err
	}
	likeCounts, err := s.likes.BatchCount(ctx, like.BizComment, ids)
	if err != nil {
		return nil, err
	}
	likedMap, err := s.likes.BatchIsLiked(ctx, like.BizComment, viewer, ids)
	if err != nil {
		return nil, err
	}
	reactions, err := s.store.reactions(ctx, viewer, ids)
	if err != nil {
		return nil, err
	}
	result := make(map[int64]Item, len(rows))
	for _, row := range rows {
		creator, ok := users[row.UserID]
		if !ok {
			return nil, fmt.Errorf("评论作者 %d 不存在", row.UserID)
		}
		myReaction := reactions[row.ID]
		if likedMap[row.ID] {
			myReaction = 1
		} else if myReaction == 1 {
			myReaction = 0
		}
		likeCount := row.LikeCount
		if live, ok := likeCounts[row.ID]; ok {
			likeCount = int(live)
		}
		item := Item{ID: row.ID, VideoID: row.VideoID, RootID: row.RootID, ParentID: row.ParentID, Content: row.Content,
			LikeCount: likeCount, ReplyCount: row.ReplyCount, IsPinned: row.IsPinned, IsUPLiked: row.IsUPLiked,
			MyReaction: myReaction, CreatedAt: row.CreatedAt,
			Author: author{creator.ID, creator.Nickname, creator.AvatarURL, creator.ID == up}}
		if row.ReplyToUserID != 0 {
			recipient, ok := users[row.ReplyToUserID]
			if !ok {
				return nil, fmt.Errorf("评论被回复用户 %d 不存在", row.ReplyToUserID)
			}
			item.ReplyToUser = &replyUser{recipient.ID, recipient.Nickname}
		}
		result[row.ID] = item
	}
	return result, nil
}

func (s *Service) Create(ctx context.Context, bvid string, userID, parentID int64, content string) (Item, error) {
	var item Item
	err := s.store.inTransaction(ctx, func(ctx context.Context) error {
		video, err := s.videos.PublishedVideo(ctx, bvid)
		if err != nil {
			return err
		}
		newRow := row{ID: s.ids.Next(), VideoID: video.ID, UserID: userID, Content: content, CreatedAt: time.Now().UTC().Truncate(time.Second)}
		receiver := video.AuthorID
		if parentID != 0 {
			// 回复子评论时归入同一条根评论。
			parent, err := s.resolveParent(ctx, video.ID, parentID)
			if err != nil {
				return err
			}
			newRow.ParentID = parent.ID
			newRow.RootID = parent.ID
			receiver = parent.UserID
			if parent.RootID != 0 {
				newRow.RootID = parent.RootID
				newRow.ReplyToUserID = parent.UserID
			}
		}
		if err := s.store.insert(ctx, newRow); err != nil {
			return err
		}
		if newRow.RootID != 0 {
			// 条件更新确认根评论仍可回复，否则撤销此次写入。
			if err := s.store.countNewReply(ctx, newRow.RootID); err != nil {
				return err
			}
		}
		if err := s.store.saveDelta(ctx, s.ids.Next(), video.ID, 1); err != nil {
			return err
		}
		// 子回复通知直接被回复的用户，包含评论节选。
		excerpt := []rune(content)
		if err := s.enqueueNotification(ctx, newRow, userID, receiver, 1, string(excerpt[:min(len(excerpt), 120)])); err != nil {
			return err
		}
		// 组装成功后才提交评论和待投递统计。
		group, err := s.assemble(ctx, []row{newRow}, video.AuthorID, userID)
		if err != nil {
			return err
		}
		item = group[newRow.ID]
		return nil
	})
	if err == nil {
		s.notify()
	}
	return item, err
}

func (s *Service) resolveParent(ctx context.Context, videoID, parentID int64) (row, error) {
	target, err := s.store.active(ctx, parentID, false)
	if err != nil {
		return row{}, err
	}
	if target.VideoID != videoID {
		return row{}, httptransport.ErrCommentNotFound
	}
	if target.RootID != 0 {
		root, err := s.store.active(ctx, target.RootID, false)
		if err != nil {
			return row{}, err
		}
		if root.VideoID != target.VideoID || root.RootID != 0 {
			return row{}, httptransport.ErrCommentNotFound
		}
	}
	return target, nil
}

func (s *Service) Delete(ctx context.Context, id, userID int64) (int64, error) {
	var count int64
	err := s.store.inTransaction(ctx, func(ctx context.Context) error {
		target, err := s.store.active(ctx, id, false)
		if err != nil {
			return err
		}
		video, err := s.videos.CommentVideoByID(ctx, target.VideoID, false)
		if err != nil {
			return err
		}
		if target.UserID != userID && video.AuthorID != userID {
			return httptransport.ErrForbidden
		}
		if target.RootID != 0 {
			if err := s.store.decrementReplies(ctx, target.RootID); err != nil {
				return err
			}
		}
		// 仅仍有效的评论计入删除统计。
		deleted, err := s.store.deleteComment(ctx, target.ID)
		if err != nil {
			return err
		}
		if !deleted {
			return httptransport.ErrCommentNotFound
		}
		count = 1
		if target.RootID == 0 {
			replies, err := s.store.deleteReplies(ctx, target.ID)
			count += replies
			if err != nil {
				return err
			}
		}
		return s.store.saveDelta(ctx, s.ids.Next(), target.VideoID, -count)
	})
	if err == nil {
		s.notify()
	}
	return count, err
}

// React 处理评论点赞、点踩与取消表态；点赞走统一点赞模块无行锁，低频点踩独立维护互斥关系。
func (s *Service) React(ctx context.Context, id, userID int64, kind uint8) (reactionResponse, error) {
	// 1. 校验评论有效且所属视频已发布（不再对评论行加 FOR UPDATE 悲观锁）。
	target, err := s.store.active(ctx, id, false)
	if err != nil {
		return reactionResponse{}, err
	}
	published, err := s.videos.CommentVideoByID(ctx, target.VideoID, false)
	if err != nil {
		return reactionResponse{}, err
	}
	if !published.Published {
		return reactionResponse{}, httptransport.ErrVideoNotFound
	}

	// 2. 统一通过点赞模块切换点赞状态（点赞为 true，取消或点踩自动置 false）。
	toggleRes, err := s.likes.Toggle(ctx, like.BizComment, userID, id, kind == 1)
	if err != nil {
		return reactionResponse{}, err
	}

	// 3. 维护低频点踩互斥记录与 UP 主点赞标记。
	if kind == 2 {
		if err := s.store.upsertReaction(ctx, s.ids.Next(), userID, id, 2); err != nil {
			return reactionResponse{}, err
		}
	} else {
		if err := s.store.deleteReaction(ctx, userID, id); err != nil {
			return reactionResponse{}, err
		}
	}
	isUPLiked := target.IsUPLiked
	if userID == published.AuthorID {
		wantUPLiked := kind == 1
		if wantUPLiked != target.IsUPLiked {
			if err := s.store.setUPLiked(ctx, id, wantUPLiked); err != nil {
				return reactionResponse{}, err
			}
		}
		isUPLiked = wantUPLiked
	}
	return reactionResponse{
		MyReaction: kind,
		LikeCount:  int(toggleRes.LikeCount),
		IsUPLiked:  isUPLiked,
	}, nil
}

// ApplyLikeDeltas 按评论 ID 顺序批量应用点赞聚合净增量至 comment.like_count，供热评排序使用。
func (s *Service) ApplyLikeDeltas(ctx context.Context, deltas map[int64]int64) error {
	ids := make([]int64, 0, len(deltas))
	for id, delta := range deltas {
		if delta != 0 {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err := s.store.applyLikeDelta(ctx, id, deltas[id]); err != nil {
			return err
		}
	}
	return nil
}

// AuthorsByIDs 批量查询一组评论的作者用户 ID，供点赞落库后异步生成评论点赞通知。
func (s *Service) AuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	return s.store.authorsByIDs(ctx, ids)
}

func (s *Service) enqueueNotification(ctx context.Context, target row, sender, receiver int64, kind uint8, content string) error {
	if sender == receiver {
		return nil
	}
	event := mq.NotificationEvent{
		ID: s.ids.Next(), ReceiverID: receiver, SenderID: sender,
		NotifyType: kind, TargetType: 2, TargetID: &target.ID, Content: content, CreatedAt: time.Now().UTC(),
	}
	return s.outbox.Enqueue(ctx, event.ID, mq.NotificationTopic, event)
}

func (s *Service) Pin(ctx context.Context, id, userID int64, wanted bool) error {
	return s.store.inTransaction(ctx, func(ctx context.Context) error {
		target, err := s.store.active(ctx, id, false)
		if err != nil {
			return err
		}
		// 同一视频的置顶请求共用视频行锁。
		video, err := s.videos.CommentVideoByID(ctx, target.VideoID, true)
		if err != nil {
			return err
		}
		if video.AuthorID != userID {
			return httptransport.ErrForbidden
		}
		target, err = s.store.active(ctx, id, true)
		if err != nil {
			return err
		}
		if target.RootID != 0 {
			return httptransport.ErrInvalidParams
		}
		if wanted {
			if err := s.store.clearOtherPins(ctx, video.ID, id); err != nil {
				return err
			}
		}
		return s.store.setPinned(ctx, id, wanted)
	})
}
