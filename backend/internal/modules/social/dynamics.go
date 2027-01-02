package social

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/pkg/media"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

const cleanupTopic = "cleanup_images"

// CreateDynamic 转正配图并在单事务内写入图文动态、本人收件箱及粉丝分发 Outbox 事件。
func (s *Service) CreateDynamic(ctx context.Context, owner int64, input dynamicInput) (DynamicItem, error) {
	// 1. 校验发布者存在并在事务外将配图从临时目录转正。
	authors, err := s.users.PublicSummariesByIDs(ctx, []int64{owner})
	if err != nil {
		return DynamicItem{}, err
	}
	author, ok := authors[owner]
	if !ok {
		return DynamicItem{}, httptransport.ErrUserNotFound
	}
	urls := make([]string, 0, len(input.ImageURLs))
	for _, value := range input.ImageURLs {
		public, err := media.PromoteOwnedImage(ctx, s.objects, "dynamics", owner, value)
		if errors.Is(err, media.ErrInvalidImage) {
			err = httptransport.ErrInvalidParams
		}
		if err != nil {
			return DynamicItem{}, s.discardPromotedImages(ctx, urls, err)
		}
		urls = append(urls, public)
	}
	payload, err := json.Marshal(urls)
	if err != nil {
		return DynamicItem{}, s.discardPromotedImages(ctx, urls, err)
	}

	// 2. 在事务内提交动态记录、写入作者本人收件箱并记录分发 Outbox。
	row := dynamicRow{
		position: position{ID: s.ids.Next(), CreatedAt: time.Now().UTC().Truncate(time.Second)},
		UserID:   owner,
		Kind:     2,
		Content:  input.Content,
		Images:   payload,
	}
	err = s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		if err := s.repo.InsertDynamic(txCtx, row); err != nil {
			return err
		}
		if err := s.repo.InsertInboxBatch(txCtx, row, []int64{owner}); err != nil {
			return err
		}
		return s.outbox.Enqueue(txCtx, s.ids.Next(), mq.DynamicFanoutTopic,
			mq.DynamicFanoutEvent{DynamicID: row.ID, AuthorID: owner, PublishedAt: row.CreatedAt})
	})
	if err != nil {
		return DynamicItem{}, s.discardPromotedImages(ctx, urls, err)
	}
	s.notify()
	return DynamicItem{
		ID:        row.ID,
		Type:      row.Kind,
		Content:   row.Content,
		ImageURLs: urls,
		CreatedAt: row.CreatedAt,
		Author:    author,
	}, nil
}

// DeleteDynamic 校验动态归属，同事务删除动态正文与收件箱索引，并在提交后回收配图对象。
func (s *Service) DeleteDynamic(ctx context.Context, owner, id int64) error {
	var urls []string
	var cleanupID int64
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		row, err := s.findDynamic(txCtx, id)
		if err != nil {
			return err
		}
		if row.UserID != owner {
			return httptransport.ErrForbidden
		}
		deleted, err := s.repo.DeleteDynamic(txCtx, id)
		if err != nil {
			return err
		}
		if !deleted {
			return httptransport.ErrDynamicNotFound
		}
		if err := s.repo.DeleteInboxEntries(txCtx, id); err != nil {
			return err
		}
		if row.Kind == 2 && len(row.Images) > 0 {
			if err := json.Unmarshal(row.Images, &urls); err != nil {
				return err
			}
			if len(urls) > 0 {
				cleanupID = s.ids.Next()
				return s.outbox.Enqueue(txCtx, cleanupID, cleanupTopic, urls)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if cleanupID != 0 {
		if err := s.removeImages(ctx, urls); err != nil {
			s.logger.WarnContext(ctx, "删除动态后安排配图清理", "error", err)
			s.notify()
			return nil
		}
		return s.outbox.Delete(ctx, cleanupID)
	}
	return nil
}

// Feed 查询混合推拉关注流：合并个人收件箱（普通作者写扩散）与大 V 发件箱（读扩散）结果。
func (s *Service) Feed(ctx context.Context, viewer, author int64, kind uint8, p cursorPage) (pageResult[DynamicItem], error) {
	// 1. 查询当前用户关注集合并筛选出正常状态账号及大 V 名单。
	following, err := s.repo.FindFollowingIDs(ctx, viewer)
	if err != nil {
		return pageResult[DynamicItem]{}, err
	}
	accounts, err := s.activeAccounts(ctx, following)
	if err != nil {
		return pageResult[DynamicItem]{}, err
	}
	if author != 0 && author != viewer {
		if _, ok := accounts[author]; !ok {
			return dynamicPage(p, []DynamicItem{}, nil), nil
		}
	}
	var large []int64
	for id, row := range accounts {
		if (author == 0 || author == id) && row.Followers >= int64(s.threshold) {
			large = append(large, id)
		}
	}
	allowsAuthor := func(authorID int64) bool {
		_, follows := accounts[authorID]
		return authorID == viewer || follows
	}

	// 2. 读取个人收件箱与大 V 原始动态并按动态 ID 去重归并。
	inbox, err := s.visible(ctx, viewer, p, func(after *position) ([]candidate, error) {
		return s.inboxCandidates(ctx, viewer, author, kind, allowsAuthor, after)
	}, func(dynamicRow) bool { return true })
	if err != nil {
		return pageResult[DynamicItem]{}, err
	}
	merged := make(map[int64]DynamicItem, len(inbox))
	for _, item := range inbox {
		merged[item.ID] = item
	}
	for i := 0; i < len(large); i += 500 {
		chunk := large[i:min(i+500, len(large))]
		stream, err := s.visible(ctx, viewer, p, func(after *position) ([]candidate, error) {
			return s.postCandidates(ctx, chunk, kind, after)
		}, func(dynamicRow) bool { return true })
		if err != nil {
			return pageResult[DynamicItem]{}, err
		}
		for _, item := range stream {
			merged[item.ID] = item
		}
	}

	// 3. 按发布时间与动态 ID 倒序排序并截断输出当前页与下一页游标。
	items := make([]DynamicItem, 0, len(merged))
	for _, item := range merged {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID > items[j].ID
		}
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
	return dynamicPage(p, items, nil), nil
}

// UserDynamics 游标分页查询指定用户的个人空间动态列表及可见总数。
func (s *Service) UserDynamics(ctx context.Context, viewer, owner int64, kind uint8, p cursorPage) (pageResult[DynamicItem], error) {
	if _, err := s.users.SocialAccount(ctx, owner); err != nil {
		return pageResult[DynamicItem]{}, err
	}
	items, err := s.visible(ctx, viewer, p, func(after *position) ([]candidate, error) {
		return s.postCandidates(ctx, []int64{owner}, kind, after)
	}, func(dynamicRow) bool { return true })
	if err != nil {
		return pageResult[DynamicItem]{}, err
	}
	total, err := s.countVisiblePosts(ctx, owner, kind)
	if err != nil {
		return pageResult[DynamicItem]{}, err
	}
	return dynamicPage(p, items, &total), nil
}

// LikeDynamic 校验动态存在后委托统一点赞中心执行动态点赞或取消点赞。
func (s *Service) LikeDynamic(ctx context.Context, userID, dynamicID int64, wanted bool) (dynamicLikeResponse, error) {
	if _, err := s.findDynamic(ctx, dynamicID); err != nil {
		return dynamicLikeResponse{}, err
	}
	res, err := s.likes.Toggle(ctx, like.BizDynamic, userID, dynamicID, wanted)
	if err != nil {
		return dynamicLikeResponse{}, err
	}
	return dynamicLikeResponse{Liked: res.Liked, Delta: res.Delta, LikeCount: res.LikeCount}, nil
}

// DynamicAuthorsByIDs 批量查询动态 ID 对应的发布者用户 ID，供点赞通知回调使用。
func (s *Service) DynamicAuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	rows, err := s.repo.FindDynamicsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	authors := make(map[int64]int64, len(rows))
	for _, row := range rows {
		authors[row.ID] = row.UserID
	}
	return authors, nil
}

// findDynamic 按主键读取动态记录并将 sql.ErrNoRows 映射为动态不存在业务错误。
func (s *Service) findDynamic(ctx context.Context, id int64) (dynamicRow, error) {
	row, err := s.repo.FindDynamicByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return dynamicRow{}, httptransport.ErrDynamicNotFound
	}
	return row, err
}

// discardPromotedImages 在动态创建失败时清理已转正的配图对象并合并返回错误。
func (s *Service) discardPromotedImages(ctx context.Context, urls []string, cause error) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(cause, s.removeImages(cleanup, urls))
}

// removeImages 批量删除 MinIO 中属于动态目录的配图对象。
func (s *Service) removeImages(ctx context.Context, urls []string) error {
	var result error
	for _, value := range urls {
		if key, ok := media.PublicImageKey("dynamics", value); ok {
			result = errors.Join(result, s.objects.RemoveObject(ctx, key))
		}
	}
	return result
}

// dynamicItems 批量查询作者摘要、公开视频卡片与实时点赞状态，在内存中拼装完整动态展示列表。
func (s *Service) dynamicItems(ctx context.Context, viewer int64, rows []dynamicRow) ([]DynamicItem, error) {
	dynamicIDs := make([]int64, 0, len(rows))
	userIDs := make([]int64, 0, len(rows))
	videoIDs := make([]int64, 0, len(rows))
	for _, row := range rows {
		dynamicIDs = append(dynamicIDs, row.ID)
		userIDs = append(userIDs, row.UserID)
		if row.VideoID != nil {
			videoIDs = append(videoIDs, *row.VideoID)
		}
	}
	authors, err := s.summaries(ctx, userIDs)
	if err != nil {
		return nil, err
	}
	videos, err := s.videos.SummariesByIDs(ctx, videoIDs)
	if err != nil {
		return nil, err
	}
	var likeCounts map[int64]int64
	var likedStates map[int64]bool
	if s.likes != nil && len(dynamicIDs) > 0 {
		if counts, err := s.likes.BatchCount(ctx, like.BizDynamic, dynamicIDs); err != nil {
			s.logger.WarnContext(ctx, "批量读取动态实时点赞数失败", "error", err)
		} else {
			likeCounts = counts
		}
		if viewer > 0 {
			if states, err := s.likes.BatchIsLiked(ctx, like.BizDynamic, viewer, dynamicIDs); err != nil {
				s.logger.WarnContext(ctx, "批量读取动态点赞状态失败", "user_id", viewer, "error", err)
			} else {
				likedStates = states
			}
		}
	}
	output := make([]DynamicItem, 0, len(rows))
	for _, row := range rows {
		author, ok := authors[row.UserID]
		if !ok {
			continue
		}
		item := DynamicItem{
			ID:        row.ID,
			Type:      row.Kind,
			Content:   row.Content,
			ImageURLs: []string{},
			CreatedAt: row.CreatedAt,
			Author:    author,
			LikeCount: likeCounts[row.ID],
			Liked:     likedStates[row.ID],
		}
		if row.Kind == 1 {
			if row.VideoID == nil {
				continue
			}
			summary, ok := videos[*row.VideoID]
			if !ok {
				continue
			}
			item.Video = toVideoCard(summary)
		} else if len(row.Images) > 0 {
			if err := json.Unmarshal(row.Images, &item.ImageURLs); err != nil {
				return nil, err
			}
			if item.ImageURLs == nil {
				item.ImageURLs = []string{}
			}
		}
		output = append(output, item)
	}
	return output, nil
}

// candidate 表示游标推进批次中的单条候选动态，row 为 nil 时仅用于保留游标位点。
type candidate struct {
	position
	row *dynamicRow // 可见候选的动态记录，被过滤时为空
}

// visible 循环按游标分批读取候选动态并过滤不可见内容，直至收齐一页加一条或扫描结束。
func (s *Service) visible(ctx context.Context, viewer int64, p cursorPage, load func(*position) ([]candidate, error), allows func(dynamicRow) bool) ([]DynamicItem, error) {
	result := make([]DynamicItem, 0, p.Size+1)
	after := p.After
	for len(result) < p.Size+1 {
		rows, err := load(after)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			break
		}
		batch := make([]dynamicRow, 0, len(rows))
		for _, entry := range rows {
			if entry.row != nil && allows(*entry.row) {
				batch = append(batch, *entry.row)
			}
		}
		items, err := s.dynamicItems(ctx, viewer, batch)
		if err != nil {
			return nil, err
		}
		result = append(result, items[:min(len(items), p.Size+1-len(result))]...)
		last := rows[len(rows)-1].position
		after = &last
	}
	return result, nil
}

// postCandidates 从 dynamic_post 分批读取候选动态。
func (s *Service) postCandidates(ctx context.Context, authors []int64, kind uint8, after *position) ([]candidate, error) {
	rows, err := s.repo.FindPostBatch(ctx, authors, kind, after)
	if err != nil {
		return nil, err
	}
	result := make([]candidate, 0, len(rows))
	for i := range rows {
		result = append(result, candidate{position: rows[i].position, row: &rows[i]})
	}
	return result, nil
}

// inboxCandidates 从 dynamic_inbox 分批读取收件箱候选，视频动态复用冗余字段免回表，图文动态按需回查正文。
func (s *Service) inboxCandidates(ctx context.Context, viewer, author int64, kind uint8, allowsAuthor func(int64) bool, after *position) ([]candidate, error) {
	entries, err := s.repo.FindInboxBatch(ctx, viewer, author, kind, after)
	if err != nil {
		return nil, err
	}
	textIDs := make([]int64, 0, len(entries))
	for _, entry := range entries {
		if allowsAuthor(entry.AuthorID) && entry.Kind == 2 {
			textIDs = append(textIDs, entry.ID)
		}
	}
	rows, err := s.repo.FindDynamicsByIDs(ctx, textIDs)
	if err != nil {
		return nil, err
	}
	lookup := make(map[int64]*dynamicRow, len(rows))
	for i := range rows {
		lookup[rows[i].ID] = &rows[i]
	}
	result := make([]candidate, 0, len(entries))
	for _, entry := range entries {
		if !allowsAuthor(entry.AuthorID) {
			result = append(result, candidate{position: entry.position})
			continue
		}
		if entry.Kind == 1 {
			row := dynamicRow{position: entry.position, UserID: entry.AuthorID, Kind: entry.Kind, VideoID: entry.VideoID}
			result = append(result, candidate{position: entry.position, row: &row})
			continue
		}
		result = append(result, candidate{position: entry.position, row: lookup[entry.ID]})
	}
	return result, nil
}

// countVisiblePosts 统计指定用户当前对外可见的图文与已发布视频动态总数。
func (s *Service) countVisiblePosts(ctx context.Context, owner int64, kind uint8) (int64, error) {
	var total int64
	if kind != 1 {
		var err error
		total, err = s.repo.CountTextPosts(ctx, owner)
		if err != nil {
			return 0, err
		}
	}
	if kind != 2 {
		ids, err := s.repo.FindPostedVideoIDs(ctx, owner)
		if err != nil {
			return 0, err
		}
		for i := 0; i < len(ids); i += 500 {
			visible, err := s.videos.PublishedIDs(ctx, ids[i:min(i+500, len(ids))])
			if err != nil {
				return 0, err
			}
			total += int64(len(visible))
		}
	}
	return total, nil
}

// dynamicPage 截断当前页动态列表并根据最后一条实际返回动态生成下一页游标。
func dynamicPage(p cursorPage, items []DynamicItem, total *int64) pageResult[DynamicItem] {
	more := p.more(len(items))
	items = items[:min(len(items), p.Size)]
	result := pageResult[DynamicItem]{Items: items, Total: total, PageSize: p.Size, HasMore: more}
	if more {
		last := items[len(items)-1]
		result.NextCursor = nextCursor(p, position{ID: last.ID, CreatedAt: last.CreatedAt}, true)
	}
	return result
}

// ensureVideoDynamic 为首次发布的视频幂等创建投稿动态并写入作者本人收件箱，作者删帖后重投不重建。
func (s *Service) ensureVideoDynamic(ctx context.Context, event mq.DynamicFanoutEvent) (int64, error) {
	var id int64
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		inserted, err := s.repo.RecordVideoPublication(txCtx, event.VideoID)
		if err != nil {
			return err
		}
		if !inserted {
			id, err = s.repo.FindDynamicIDByVideo(txCtx, event.VideoID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		if event.PublishedAt.IsZero() {
			return fmt.Errorf("视频 %d 缺少发布时间", event.VideoID)
		}
		row := dynamicRow{
			position: position{ID: s.ids.Next(), CreatedAt: event.PublishedAt},
			UserID:   event.AuthorID,
			Kind:     1,
			VideoID:  &event.VideoID,
		}
		if err := s.repo.InsertDynamic(txCtx, row); err != nil {
			return err
		}
		if err := s.repo.InsertInboxBatch(txCtx, row, []int64{row.UserID}); err != nil {
			return err
		}
		id = row.ID
		return nil
	})
	return id, err
}
