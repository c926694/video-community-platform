package interaction

import (
	"context"
	"errors"
	"log/slog"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

type Service struct {
	users         *user.Service
	videos        *video.Service
	likes         *like.Service
	store         *Store
	publisher     *mq.Producer
	outbox        *outbox.Store
	behavior      *mq.BehaviorPublisher
	ids           *snowflake.Generator
	logger        *slog.Logger
	wake          chan struct{}
	dailyCheckins dailyCheckins
}

func NewService(users *user.Service, videos *video.Service, likes *like.Service, store *Store, publisher *mq.Producer, behavior *mq.BehaviorPublisher, ids *snowflake.Generator, logger *slog.Logger, socialOutbox *outbox.Store) *Service {
	return &Service{users: users, videos: videos, likes: likes, store: store, publisher: publisher, behavior: behavior, ids: ids, logger: logger, wake: make(chan struct{}, 1), outbox: socialOutbox}
}

func (s *Service) writeInteraction(ctx context.Context, run func(context.Context) error) error {
	err := s.store.inTransaction(ctx, run)
	if err == nil {
		s.wakeOutbox()
	}
	return err
}

func (s *Service) wakeOutbox() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) delta(ctx context.Context, videoID int64, like, coin, favorite, share int) error {
	if like == 0 && coin == 0 && favorite == 0 && share == 0 {
		return nil
	}
	return s.store.saveDelta(ctx, mq.VideoStatDelta{EventID: s.ids.Next(), VideoID: videoID,
		LikeDelta: int64(like), CoinDelta: int64(coin), FavoriteDelta: int64(favorite), ShareDelta: int64(share)})
}

func (s *Service) State(ctx context.Context, userID int64, bvid string) (stateResponse, error) {
	video, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return stateResponse{}, err
	}
	liked, err := s.likes.IsLiked(ctx, like.BizVideo, userID, video.ID)
	if err != nil {
		return stateResponse{}, err
	}
	row, err := s.store.interaction(ctx, userID, video.ID)
	if err != nil {
		return stateResponse{}, err
	}
	folders, err := s.store.favoriteIDs(ctx, userID, video.ID)
	if err != nil {
		return stateResponse{}, err
	}
	balance, err := s.users.CoinBalance(ctx, userID)
	if err != nil {
		return stateResponse{}, err
	}
	// 进度与历史接口采用相同的热数据及删除标记。
	progress, err := s.progressForVideo(ctx, userID, video.ID)
	if err != nil {
		return stateResponse{}, err
	}
	return stateResponse{Liked: liked, CoinCount: row.CoinCount, Favorited: len(folders) > 0, FolderIDs: stringIDs(folders), Balance: balance, Progress: progress}, nil
}

// Like 委托统一点赞模块执行视频点赞或取消点赞，不在接口热路径同步写库。
func (s *Service) Like(ctx context.Context, userID int64, bvid string, wanted bool) (likeResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return likeResponse{}, err
	}
	res, err := s.likes.Toggle(ctx, like.BizVideo, userID, published.ID, wanted)
	if err != nil {
		return likeResponse{}, err
	}
	if res.Delta == 1 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorLike)
	}
	return likeResponse{Liked: res.Liked, Delta: res.Delta}, nil
}

// LikedVideos 按最近点赞时间倒序分页返回当前用户赞过的已发布视频列表。
func (s *Service) LikedVideos(ctx context.Context, userID int64, p page) (likedVideosPage, error) {
	// 1. 从统一点赞模块读取当前页按点赞时间倒序排列的视频 ID 列表。
	targetPage, err := s.likes.ListLikedTargets(ctx, like.BizVideo, userID, p.Page, p.PageSize)
	if err != nil {
		return likedVideosPage{}, err
	}
	// 2. 批量组装可见视频摘要并严格保持点赞倒序。
	summaries, err := s.videos.SummariesByIDs(ctx, targetPage.TargetIDs)
	if err != nil {
		return likedVideosPage{}, err
	}
	items := make([]video.Summary, 0, len(targetPage.TargetIDs))
	for _, id := range targetPage.TargetIDs {
		if item, ok := summaries[id]; ok {
			items = append(items, item)
		}
	}
	return likedVideosPage{
		Items:   items,
		Total:   targetPage.Total,
		HasMore: targetPage.HasMore,
		page:    p,
	}, nil
}

func (s *Service) Coin(ctx context.Context, userID int64, bvid string, count int, request string) (coinResponse, error) {
	video, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return coinResponse{}, err
	}
	if video.AuthorID == userID {
		return coinResponse{}, httptransport.ErrCannotCoinOwnVideo
	}
	var result coinResponse
	var debited bool
	err = s.writeInteraction(ctx, func(ctx context.Context) error {
		// 同一账户的扣款串行读取投币额度与请求流水。
		if err := s.users.LockForUpdate(ctx, userID); err != nil {
			return err
		}
		row, err := s.store.interaction(ctx, userID, video.ID)
		if err != nil {
			return err
		}
		ledger, exists, err := s.store.ledger(ctx, userID, request)
		if err != nil {
			return err
		}
		if exists {
			if ledger.VideoID != video.ID || ledger.CoinCount != count {
				return httptransport.ErrInvalidParams
			}
			result = coinResponse{row.CoinCount, ledger.CoinCount, ledger.BalanceAfter}
			return nil
		}
		if row.CoinCount+count > 2 {
			return httptransport.ErrCoinLimitReached
		}
		// 同一事务完成扣币、流水和统计待投递记录。
		result.Balance, err = s.debit(ctx, userID, video.ID, count, request)
		if err != nil {
			return err
		}
		row.CoinCount += count
		result.CoinCount, result.AddedCoins = row.CoinCount, count
		if err := s.store.saveCoinCount(ctx, s.ids.Next(), userID, video.ID, row.CoinCount); err != nil {
			return err
		}
		debited = true
		return s.delta(ctx, video.ID, 0, count, 0, 0)
	})
	// 旧请求的回执包含原投币量，只有本次扣款才记录行为。
	if err == nil && debited {
		s.behavior.Report(ctx, userID, video.ID, mq.BehaviorCoin)
	}
	return result, err
}

func (s *Service) debit(ctx context.Context, userID, videoID int64, count int, request string) (int, error) {
	balance, err := s.users.ChangeCoins(ctx, userID, -count)
	if err != nil {
		return balance, err
	}
	if err := s.store.addLedger(ctx, s.ids.Next(), userID, videoID, request, count, balance); err != nil {
		return 0, err
	}
	return balance, nil
}

// Triple 作为编排层，在事务内完成投币与收藏、在事务外调用统一点赞模块，允许部分成功。
func (s *Service) Triple(ctx context.Context, userID int64, bvid, request string) (tripleResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return tripleResponse{}, err
	}
	result := tripleResponse{Favorited: true}
	// 1. 在 MySQL 事务内完成强一致的投币扣款与收藏夹写入。
	err = s.writeInteraction(ctx, func(ctx context.Context) error {
		if published.AuthorID != userID {
			// 三连有资格扣款时，沿用投币的账户与互动记录写入顺序。
			if err := s.users.LockForUpdate(ctx, userID); err != nil {
				return err
			}
		}
		row, err := s.store.interaction(ctx, userID, published.ID)
		if err != nil {
			return err
		}
		// 已收藏的视频保留其收藏夹，首次收藏才使用默认夹。
		folders, err := s.favoriteForTriple(ctx, userID, published.ID)
		if err != nil {
			return err
		}
		result.FolderIDs, result.FavoriteDelta = folders.FolderIDs, folders.Delta
		// 自己的视频和余额不足只跳过投币，赞与藏仍提交。
		if err := s.coinForTriple(ctx, userID, published, request, &row, &result); err != nil {
			return err
		}
		if result.AddedCoins > 0 {
			if err := s.store.saveCoinCount(ctx, s.ids.Next(), userID, published.ID, result.CoinCount); err != nil {
				return err
			}
		}
		return s.delta(ctx, published.ID, 0, result.AddedCoins, result.FavoriteDelta, 0)
	})
	if err != nil {
		return result, err
	}

	// 2. 在事务外调用统一点赞模块完成补赞，避免异步点赞与同步扣币争抢同一行锁。
	likeRes, likeErr := s.likes.Toggle(ctx, like.BizVideo, userID, published.ID, true)
	if likeErr != nil {
		s.logger.WarnContext(ctx, "一键三连中点赞子步骤失败，保留已完成的投币与收藏", "user_id", userID, "video_id", published.ID, "error", likeErr)
	} else {
		result.Liked = likeRes.Liked
		result.LikeDelta = likeRes.Delta
	}

	// 3. 上报本次实际发生的推荐行为事件。
	if result.LikeDelta > 0 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorLike)
	}
	if result.FavoriteDelta > 0 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorFavorite)
	}
	if result.AddedCoins > 0 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorCoin)
	}
	return result, nil
}

func (s *Service) coinForTriple(ctx context.Context, userID int64, published video.PublishedVideo, request string, row *interactionRow, result *tripleResponse) error {
	ledger, exists, err := s.store.ledger(ctx, userID, request)
	if err != nil {
		return err
	}
	if exists && ledger.VideoID != published.ID {
		return httptransport.ErrInvalidParams
	}
	need := 2 - row.CoinCount
	result.CoinCount = row.CoinCount
	if need == 0 || exists {
		result.Balance, err = s.users.CoinBalance(ctx, userID)
		return err
	}
	if published.AuthorID == userID {
		result.CoinSkippedReason = "self_video"
		result.Balance, err = s.users.CoinBalance(ctx, userID)
		return err
	}
	result.Balance, err = s.debit(ctx, userID, published.ID, need, request)
	if errors.Is(err, httptransport.ErrInsufficientCoins) {
		result.CoinSkippedReason = "insufficient_coins"
		return nil
	}
	if err != nil {
		return err
	}
	row.CoinCount = 2
	result.CoinCount, result.AddedCoins = 2, need
	return nil
}
