package comment

import (
	"context"
	"database/sql"
	"errors"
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

// Service 编排两级楼中楼评论查询、发表、删除、赞踩表态、UP 主置顶与评论统计 Outbox 投递。
type Service struct {
	users     *user.Service        // 下层用户服务，用于批量查询作者与被回复者资料
	videos    *video.Service       // 下层视频服务，用于校验视频可见性与作者归属
	likes     *like.Service        // 统一点赞服务，用于评论点赞读写与批量状态查询
	repo      Repository           // MySQL 评论、表态与统计 Outbox 仓储接口
	publisher *mq.Producer         // RocketMQ 生产者
	outbox    *outbox.Store        // 社交站内通知 Outbox 存储
	ids       *snowflake.Generator // 评论与事件主键 Snowflake 生成器
	logger    *slog.Logger         // 结构化日志器
	wake      chan struct{}        // 非阻塞唤醒评论统计 Outbox 投递协程的信号通道
}

// NewService 创建评论模块业务服务实例。
func NewService(users *user.Service, videos *video.Service, likes *like.Service, repo Repository, publisher *mq.Producer, ids *snowflake.Generator, logger *slog.Logger, socialOutbox *outbox.Store) *Service {
	return &Service{
		users:     users,
		videos:    videos,
		likes:     likes,
		repo:      repo,
		publisher: publisher,
		outbox:    socialOutbox,
		ids:       ids,
		logger:    logger,
		wake:      make(chan struct{}, 1),
	}
}

// List 查询指定视频的根评论分页列表，并批量组装作者信息、实时点赞数及每条根评论的前 3 条子回复预览。
func (s *Service) List(ctx context.Context, bvid string, viewer int64, hot bool, p pagination) (rootList, error) {
	// 1. 校验视频已公开并查询当前页根评论与总数。
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return rootList{}, err
	}
	roots, err := s.repo.FindRoots(ctx, published.ID, hot, p)
	if err != nil {
		return rootList{}, err
	}
	total, all, err := s.repo.CountTotals(ctx, published.ID)
	if err != nil {
		return rootList{}, err
	}

	// 2. 批量拉取本页根评论的预览子回复，统一组装作者、实时赞数与个人表态。
	ids := make([]int64, 0, len(roots))
	for _, root := range roots {
		ids = append(ids, root.ID)
	}
	previews, err := s.repo.FindPreviews(ctx, ids)
	if err != nil {
		return rootList{}, err
	}
	group, err := s.assemble(ctx, append(roots, previews...), published.AuthorID, viewer)
	if err != nil {
		return rootList{}, err
	}

	// 3. 将子回复预览挂回各自根评论节点并保持原排序返回。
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

// Replies 分页查询指定根评论下的楼中楼子回复列表。
func (s *Service) Replies(ctx context.Context, id, viewer int64, p pagination) (replyList, error) {
	// 1. 校验根评论有效且所属视频已公开发布。
	root, err := s.activeComment(ctx, id, false)
	if err != nil {
		return replyList{}, err
	}
	if root.RootID != 0 {
		return replyList{}, httptransport.ErrCommentNotFound
	}
	published, err := s.videos.CommentVideoByID(ctx, root.VideoID, false)
	if err != nil {
		return replyList{}, err
	}
	if !published.Published {
		return replyList{}, httptransport.ErrVideoNotFound
	}

	// 2. 分页读取子回复并按原序组装对外 DTO。
	rows, total, err := s.repo.FindReplies(ctx, root.ID, p)
	if err != nil {
		return replyList{}, err
	}
	group, err := s.assemble(ctx, rows, published.AuthorID, viewer)
	if err != nil {
		return replyList{}, err
	}
	items := make([]Item, 0, len(rows))
	for _, row := range rows {
		items = append(items, group[row.ID])
	}
	return replyList{Items: items, Total: total, pagination: p}, nil
}

// Create 发表根评论或两级楼中楼回复，同事务维护回复数、统计 Outbox 与站内通知。
func (s *Service) Create(ctx context.Context, bvid string, userID, parentID int64, content string) (Item, error) {
	var item Item
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		// 1. 校验目标视频公开可见并解析父评论层级关系。
		published, err := s.videos.PublishedVideo(txCtx, bvid)
		if err != nil {
			return err
		}
		newRow := row{
			ID:        s.ids.Next(),
			VideoID:   published.ID,
			UserID:    userID,
			Content:   content,
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		receiver := published.AuthorID
		if parentID != 0 {
			parent, err := s.resolveParent(txCtx, published.ID, parentID)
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

		// 2. 写入评论记录、条件递增根评论回复数并落盘统计 Outbox 与通知 Outbox。
		if err := s.repo.Insert(txCtx, newRow); err != nil {
			return err
		}
		if newRow.RootID != 0 {
			affected, err := s.repo.IncrementReplyCount(txCtx, newRow.RootID)
			if err != nil {
				return err
			}
			if affected == 0 {
				return httptransport.ErrCommentNotFound
			}
		}
		if err := s.repo.InsertStatOutbox(txCtx, s.ids.Next(), published.ID, 1); err != nil {
			return err
		}
		excerpt := []rune(content)
		if err := s.enqueueNotification(txCtx, newRow, userID, receiver, 1, string(excerpt[:min(len(excerpt), 120)])); err != nil {
			return err
		}

		// 3. 组装响应 DTO，确保返回前作者信息完整。
		group, err := s.assemble(txCtx, []row{newRow}, published.AuthorID, userID)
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

// Delete 逻辑删除单条评论（若为根评论则连带删除其全部子回复）并记录负向统计 Outbox。
func (s *Service) Delete(ctx context.Context, id, userID int64) (int64, error) {
	var count int64
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		// 1. 核对评论有效性与删除权限（本人或视频 UP 主）。
		target, err := s.activeComment(txCtx, id, false)
		if err != nil {
			return err
		}
		published, err := s.videos.CommentVideoByID(txCtx, target.VideoID, false)
		if err != nil {
			return err
		}
		if target.UserID != userID && published.AuthorID != userID {
			return httptransport.ErrForbidden
		}

		// 2. 更新父回复计数并执行逻辑删除。
		if target.RootID != 0 {
			if err := s.repo.DecrementReplyCount(txCtx, target.RootID); err != nil {
				return err
			}
		}
		deleted, err := s.repo.SoftDeleteComment(txCtx, target.ID)
		if err != nil {
			return err
		}
		if !deleted {
			return httptransport.ErrCommentNotFound
		}
		count = 1
		if target.RootID == 0 {
			replies, err := s.repo.SoftDeleteReplies(txCtx, target.ID)
			count += replies
			if err != nil {
				return err
			}
		}

		// 3. 同事务写入负向评论统计增量。
		return s.repo.InsertStatOutbox(txCtx, s.ids.Next(), target.VideoID, -count)
	})
	if err == nil {
		s.notify()
	}
	return count, err
}

// React 处理评论点赞、点踩与取消表态；点赞走统一点赞模块无行锁，低频点踩独立维护互斥关系。
func (s *Service) React(ctx context.Context, id, userID int64, kind uint8) (reactionResponse, error) {
	// 1. 校验评论有效且所属视频已发布（不再对评论行加 FOR UPDATE 悲观锁）。
	target, err := s.activeComment(ctx, id, false)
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
		if err := s.repo.UpsertReaction(ctx, s.ids.Next(), userID, id, 2); err != nil {
			return reactionResponse{}, err
		}
	} else {
		if err := s.repo.DeleteReaction(ctx, userID, id); err != nil {
			return reactionResponse{}, err
		}
	}
	isUPLiked := target.IsUPLiked
	if userID == published.AuthorID {
		wantUPLiked := kind == 1
		if wantUPLiked != target.IsUPLiked {
			if err := s.repo.SetUPLiked(ctx, id, wantUPLiked); err != nil {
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

// Pin 设置或取消指定根评论的 UP 主置顶状态，同一视频下最多保留一条置顶评论。
func (s *Service) Pin(ctx context.Context, id, userID int64, wanted bool) error {
	return s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		// 1. 校验评论存在并锁定所属视频行以串行化同视频的置顶变更。
		target, err := s.activeComment(txCtx, id, false)
		if err != nil {
			return err
		}
		published, err := s.videos.CommentVideoByID(txCtx, target.VideoID, true)
		if err != nil {
			return err
		}
		if published.AuthorID != userID {
			return httptransport.ErrForbidden
		}

		// 2. 锁定目标评论核实仍为有效根评论，清除旧置顶并设置新状态。
		target, err = s.activeComment(txCtx, id, true)
		if err != nil {
			return err
		}
		if target.RootID != 0 {
			return httptransport.ErrInvalidParams
		}
		if wanted {
			if err := s.repo.ClearOtherPins(txCtx, published.ID, id); err != nil {
				return err
			}
		}
		return s.repo.SetPinned(txCtx, id, wanted)
	})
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
		if err := s.repo.ApplyLikeDelta(ctx, id, deltas[id]); err != nil {
			return err
		}
	}
	return nil
}

// AuthorsByIDs 批量查询一组评论的作者用户 ID，供点赞落库后异步生成评论点赞通知。
func (s *Service) AuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	return s.repo.FindAuthorsByIDs(ctx, ids)
}

// activeComment 读取单条有效评论并将 sql.ErrNoRows 映射为评论不存在业务错误。
func (s *Service) activeComment(ctx context.Context, id int64, lock bool) (row, error) {
	item, err := s.repo.FindActiveByID(ctx, id, lock)
	if errors.Is(err, sql.ErrNoRows) {
		return row{}, httptransport.ErrCommentNotFound
	}
	return item, err
}

// resolveParent 校验被回复评论及其所属根评论均有效且归属同一视频。
func (s *Service) resolveParent(ctx context.Context, videoID, parentID int64) (row, error) {
	target, err := s.activeComment(ctx, parentID, false)
	if err != nil {
		return row{}, err
	}
	if target.VideoID != videoID {
		return row{}, httptransport.ErrCommentNotFound
	}
	if target.RootID != 0 {
		root, err := s.activeComment(ctx, target.RootID, false)
		if err != nil {
			return row{}, err
		}
		if root.VideoID != target.VideoID || root.RootID != 0 {
			return row{}, httptransport.ErrCommentNotFound
		}
	}
	return target, nil
}

// assemble 批量加载评论作者、实时点赞数与当前用户的赞踩状态，并在内存中拼装为 DTO 映射。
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
	reactions, err := s.repo.FindReactionsByUser(ctx, viewer, ids)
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
		var recipient *user.PublicSummary
		if row.ReplyToUserID != 0 {
			found, ok := users[row.ReplyToUserID]
			if !ok {
				return nil, fmt.Errorf("评论被回复用户 %d 不存在", row.ReplyToUserID)
			}
			recipient = &found
		}
		result[row.ID] = toCommentItem(row, creator, recipient, up, likeCount, myReaction)
	}
	return result, nil
}

// enqueueNotification 在评论创建事务内写入站内回复通知 Outbox 事件，自回复跳过。
func (s *Service) enqueueNotification(ctx context.Context, target row, sender, receiver int64, kind uint8, content string) error {
	if sender == receiver {
		return nil
	}
	event := mq.NotificationEvent{
		ID:         s.ids.Next(),
		ReceiverID: receiver,
		SenderID:   sender,
		NotifyType: kind,
		TargetType: 2,
		TargetID:   &target.ID,
		Content:    content,
		CreatedAt:  time.Now().UTC(),
	}
	return s.outbox.Enqueue(ctx, event.ID, mq.NotificationTopic, event)
}
