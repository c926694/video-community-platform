package interaction

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/video"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Folders 查询本人或指定用户的收藏夹列表，查询本人时确保存在默认收藏夹。
func (s *Service) Folders(ctx context.Context, viewer, owner int64) ([]Folder, error) {
	if owner == 0 {
		owner = viewer
	}
	if owner == 0 {
		return nil, httptransport.ErrUnauthorized
	}
	if viewer == owner {
		if _, err := s.ensureDefault(ctx, owner); err != nil {
			return nil, err
		}
	}
	return s.repo.FindFolders(ctx, owner, viewer != owner)
}

// CreateFolder 为当前用户创建新的自定义收藏夹。
func (s *Service) CreateFolder(ctx context.Context, userID int64, input folderInput) (Folder, error) {
	row := Folder{
		ID:        s.ids.Next(),
		UserID:    userID,
		Title:     input.Title,
		IsPublic:  input.IsPublic,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	return row, s.repo.InsertFolder(ctx, row)
}

// EditFolder 校验归属并更新收藏夹标题与公开状态。
func (s *Service) EditFolder(ctx context.Context, userID, id int64, input folderInput) (Folder, error) {
	var row Folder
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		var err error
		row, err = s.ownedFolder(txCtx, userID, id)
		if err != nil {
			return err
		}
		row.Title, row.IsPublic = input.Title, input.IsPublic
		return s.repo.UpdateFolder(txCtx, row)
	})
	return row, err
}

// DeleteFolder 删除非默认收藏夹及其明细，并对不再被该用户任何收藏夹收藏的视频回写负向收藏统计。
func (s *Service) DeleteFolder(ctx context.Context, userID, id int64) error {
	return s.writeInteraction(ctx, func(txCtx context.Context) error {
		// 1. 核对收藏夹归属并保护默认收藏夹不可删除。
		folder, err := s.ownedFolder(txCtx, userID, id)
		if err != nil {
			return err
		}
		if folder.IsDefault {
			return httptransport.ErrDefaultFolderProtected
		}

		// 2. 读取原夹内视频并删除收藏夹及明细。
		videos, err := s.repo.FindVideosByFolder(txCtx, id)
		if err != nil {
			return err
		}
		if err := s.repo.DeleteFolderItems(txCtx, id); err != nil {
			return err
		}
		deleted, err := s.repo.DeleteFolder(txCtx, id)
		if err != nil {
			return err
		}
		if !deleted {
			return httptransport.ErrFavoriteFolderNotFound
		}

		// 3. 仅对已彻底移出该用户所有收藏夹的视频写入 -1 收藏人数增量。
		left, err := s.repo.FindStillFavorited(txCtx, userID, videos)
		if err != nil {
			return err
		}
		for _, videoID := range videos {
			if !left[videoID] {
				if err := s.delta(txCtx, videoID, 0, 0, -1, 0); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// FolderVideos 校验收藏夹访问权限并按收藏时间倒序分页返回已公开发布的视频列表。
func (s *Service) FolderVideos(ctx context.Context, viewer, id int64, p page) (folderVideos, error) {
	// 1. 读取收藏夹并校验私密收藏夹仅本人可见。
	folder, err := s.repo.FindFolderByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return folderVideos{}, httptransport.ErrFavoriteFolderNotFound
	}
	if err != nil {
		return folderVideos{}, err
	}
	if !folder.IsPublic && folder.UserID != viewer {
		return folderVideos{}, httptransport.ErrForbidden
	}

	// 2. 读取收藏视频 ID、按公开状态过滤并切片分页后批量组装视频摘要。
	ids, err := s.repo.FindVideosByFolder(ctx, id)
	if err != nil {
		return folderVideos{}, err
	}
	ids, err = s.publishedInOrder(ctx, ids)
	if err != nil {
		return folderVideos{}, err
	}
	start, end := p.bounds(len(ids))
	idsPage := ids[start:end]
	items, err := s.videos.SummariesByIDs(ctx, idsPage)
	if err != nil {
		return folderVideos{}, err
	}
	rows := make([]video.Summary, 0, len(idsPage))
	for _, vid := range idsPage {
		if row, ok := items[vid]; ok {
			rows = append(rows, row)
		}
	}
	return folderVideos{Folder: folder, Items: rows, Total: len(ids), page: p}, nil
}

// SetFavorites 原子替换单个视频所属的收藏夹集合，并维护收藏夹计数、视频收藏人数统计与推荐行为。
func (s *Service) SetFavorites(ctx context.Context, userID int64, bvid string, target []int64) (favoriteResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return favoriteResponse{}, err
	}
	var result favoriteResponse
	err = s.writeInteraction(ctx, func(txCtx context.Context) error {
		// 1. 确保互动汇总行存在并校验所有目标收藏夹归属当前用户。
		if err := s.repo.EnsureInteraction(txCtx, s.ids.Next(), userID, published.ID); err != nil {
			return err
		}
		folders, err := s.repo.FindFoldersByIDs(txCtx, target)
		if err != nil {
			return err
		}
		if len(folders) != len(target) {
			return httptransport.ErrFavoriteFolderNotFound
		}
		for _, folder := range folders {
			if folder.UserID != userID {
				return httptransport.ErrForbidden
			}
		}

		// 2. 应用增删差异并写入视频收藏人数净变化 Outbox。
		result, err = s.replaceFavorites(txCtx, userID, published.ID, target)
		if err != nil {
			return err
		}
		return s.delta(txCtx, published.ID, 0, 0, result.Delta, 0)
	})
	if err == nil && result.Delta == 1 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorFavorite)
	}
	return result, err
}

// publishedInOrder 分批过滤出已公开发布的视频 ID 并保持原有收藏顺序。
func (s *Service) publishedInOrder(ctx context.Context, ids []int64) ([]int64, error) {
	result := make([]int64, 0, len(ids))
	for i := 0; i < len(ids); i += 500 {
		chunk := ids[i:min(i+500, len(ids))]
		found, err := s.videos.PublishedIDs(ctx, chunk)
		if err != nil {
			return nil, err
		}
		visible := make(map[int64]bool, len(found))
		for _, id := range found {
			visible[id] = true
		}
		for _, id := range chunk {
			if visible[id] {
				result = append(result, id)
			}
		}
	}
	return result, nil
}

// replaceFavorites 计算当前与目标收藏夹集合的增删差集并更新收藏明细及各夹计数。
func (s *Service) replaceFavorites(ctx context.Context, userID, videoID int64, target []int64) (favoriteResponse, error) {
	current, err := s.repo.FindFavoriteFolderIDs(ctx, userID, videoID)
	if err != nil {
		return favoriteResponse{}, err
	}
	for _, id := range current {
		if !slices.Contains(target, id) {
			removed, err := s.repo.DeleteFavoriteItem(ctx, videoID, id)
			if err != nil {
				return favoriteResponse{}, err
			}
			if removed {
				if _, err := s.repo.ChangeFolderItemCount(ctx, id, -1); err != nil {
					return favoriteResponse{}, err
				}
			}
		}
	}
	for _, id := range target {
		if !slices.Contains(current, id) {
			if err := s.addFavorite(ctx, userID, videoID, id); err != nil {
				return favoriteResponse{}, err
			}
		}
	}
	result := favoriteResponse{Favorited: len(target) > 0, FolderIDs: stringIDs(target)}
	if len(current) == 0 && len(target) > 0 {
		result.Delta = 1
	}
	if len(current) > 0 && len(target) == 0 {
		result.Delta = -1
	}
	return result, nil
}

// favoriteForTriple 执行一键三连的收藏步骤：已收藏保留原夹，首次收藏写入默认收藏夹。
func (s *Service) favoriteForTriple(ctx context.Context, userID, videoID int64) (favoriteResponse, error) {
	folders, err := s.repo.FindFavoriteFolderIDs(ctx, userID, videoID)
	if err != nil {
		return favoriteResponse{}, err
	}
	if len(folders) > 0 {
		return favoriteResponse{Favorited: true, FolderIDs: stringIDs(folders)}, nil
	}
	folderID, err := s.ensureDefault(ctx, userID)
	if err != nil {
		return favoriteResponse{}, err
	}
	if err := s.addFavorite(ctx, userID, videoID, folderID); err != nil {
		return favoriteResponse{}, err
	}
	return favoriteResponse{Favorited: true, FolderIDs: stringIDs([]int64{folderID}), Delta: 1}, nil
}

// addFavorite 幂等插入单条收藏关系并仅在首次插入时递增收藏夹计数。
func (s *Service) addFavorite(ctx context.Context, userID, videoID, folderID int64) error {
	inserted, err := s.repo.InsertFavoriteItem(ctx, s.ids.Next(), userID, videoID, folderID)
	if err != nil || !inserted {
		return err
	}
	changed, err := s.repo.ChangeFolderItemCount(ctx, folderID, 1)
	if err == nil && !changed {
		return httptransport.ErrFavoriteFolderNotFound
	}
	return err
}

// ensureDefault 确保用户拥有默认收藏夹并返回其主键 ID。
func (s *Service) ensureDefault(ctx context.Context, userID int64) (int64, error) {
	folder, err := s.repo.FindDefaultFolder(ctx, userID)
	if !errors.Is(err, sql.ErrNoRows) {
		return folder.ID, err
	}
	folder = Folder{
		ID:        s.ids.Next(),
		UserID:    userID,
		Title:     "默认收藏夹",
		IsDefault: true,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	return s.repo.InsertDefaultFolder(ctx, folder)
}

// ownedFolder 查询指定收藏夹并校验其归属当前用户。
func (s *Service) ownedFolder(ctx context.Context, userID, id int64) (Folder, error) {
	row, err := s.repo.FindFolderByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Folder{}, httptransport.ErrFavoriteFolderNotFound
	}
	if err != nil {
		return Folder{}, err
	}
	if row.UserID != userID {
		return Folder{}, httptransport.ErrForbidden
	}
	return row, nil
}
