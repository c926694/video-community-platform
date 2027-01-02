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

// Service 编排视频点赞委托、投币、一键三连、多收藏夹、观看历史、播放削峰与每日惰性签到。
type Service struct {
	users         *user.Service         // 下层用户服务，用于余额扣减与行锁
	videos        *video.Service        // 下层视频服务，用于校验视频公开状态与摘要拼装
	likes         *like.Service         // 统一点赞服务
	repo          Repository            // MySQL 互动单表仓储接口
	checkinStore  CheckinStore          // Redis 月度签到 Bitmap 存储接口
	playBuffer    PlayBufferStore       // Redis 播放量与分享去重缓冲接口
	historyStore  HistoryStore          // Redis 观看历史热缓存与删除标记接口
	publisher     *mq.Producer          // RocketMQ 生产者
	outbox        *outbox.Store         // 社交事件 Outbox 存储
	behavior      *mq.BehaviorPublisher // 推荐行为异步投递器
	ids           *snowflake.Generator  // Snowflake 主键生成器
	logger        *slog.Logger          // 结构化日志器
	wake          chan struct{}         // 唤醒互动统计 Outbox 投递协程的信号通道
	dailyCheckins dailyCheckins         // 进程内当日已签到用户快速命中集合
}

// NewService 创建互动模块业务服务实例。
func NewService(users *user.Service, videos *video.Service, likes *like.Service, repo Repository, checkinStore CheckinStore, playBuffer PlayBufferStore, historyStore HistoryStore, publisher *mq.Producer, behavior *mq.BehaviorPublisher, ids *snowflake.Generator, logger *slog.Logger, socialOutbox *outbox.Store) *Service {
	return &Service{
		users:        users,
		videos:       videos,
		likes:        likes,
		repo:         repo,
		checkinStore: checkinStore,
		playBuffer:   playBuffer,
		historyStore: historyStore,
		publisher:    publisher,
		behavior:     behavior,
		ids:          ids,
		logger:       logger,
		wake:         make(chan struct{}, 1),
		outbox:       socialOutbox,
	}
}

// writeInteraction 在单个事务中执行互动写操作，提交成功后非阻塞唤醒统计 Outbox 投递。
func (s *Service) writeInteraction(ctx context.Context, run func(context.Context) error) error {
	err := s.repo.InTransaction(ctx, run)
	if err == nil {
		s.wakeOutbox()
	}
	return err
}

// wakeOutbox 非阻塞发送互动统计待发唤醒信号。
func (s *Service) wakeOutbox() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// delta 在事务内写入一条非零的互动统计待投递增量记录。
func (s *Service) delta(ctx context.Context, videoID int64, likeDelta, coinDelta, favoriteDelta, shareDelta int) error {
	if likeDelta == 0 && coinDelta == 0 && favoriteDelta == 0 && shareDelta == 0 {
		return nil
	}
	return s.repo.InsertStatOutbox(ctx, mq.VideoStatDelta{
		EventID:       s.ids.Next(),
		VideoID:       videoID,
		LikeDelta:     int64(likeDelta),
		CoinDelta:     int64(coinDelta),
		FavoriteDelta: int64(favoriteDelta),
		ShareDelta:    int64(shareDelta),
	})
}

// State 汇总查询登录用户对指定视频的点赞、投币、收藏夹、硬币余额与最近观看进度。
func (s *Service) State(ctx context.Context, userID int64, bvid string) (stateResponse, error) {
	// 1. 校验目标视频已公开发布。
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return stateResponse{}, err
	}

	// 2. 分别读取点赞状态、投币累计、所属收藏夹、账户余额与观看续播进度。
	liked, err := s.likes.IsLiked(ctx, like.BizVideo, userID, published.ID)
	if err != nil {
		return stateResponse{}, err
	}
	row, err := s.repo.FindInteraction(ctx, userID, published.ID)
	if err != nil {
		return stateResponse{}, err
	}
	folders, err := s.repo.FindFavoriteFolderIDs(ctx, userID, published.ID)
	if err != nil {
		return stateResponse{}, err
	}
	balance, err := s.users.CoinBalance(ctx, userID)
	if err != nil {
		return stateResponse{}, err
	}
	progress, err := s.progressForVideo(ctx, userID, published.ID)
	if err != nil {
		return stateResponse{}, err
	}
	return stateResponse{
		Liked:     liked,
		CoinCount: row.CoinCount,
		Favorited: len(folders) > 0,
		FolderIDs: stringIDs(folders),
		Balance:   balance,
		Progress:  progress,
	}, nil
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

// Coin 执行视频投币：锁定账户、按请求 ID 幂等防重、扣减硬币、记录流水并写入统计 Outbox。
func (s *Service) Coin(ctx context.Context, userID int64, bvid string, count int, request string) (coinResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return coinResponse{}, err
	}
	if published.AuthorID == userID {
		return coinResponse{}, httptransport.ErrCannotCoinOwnVideo
	}
	var result coinResponse
	var debited bool
	err = s.writeInteraction(ctx, func(txCtx context.Context) error {
		// 1. 锁定账户串行校验投币额度与幂等请求流水。
		if err := s.users.LockForUpdate(txCtx, userID); err != nil {
			return err
		}
		row, err := s.repo.FindInteraction(txCtx, userID, published.ID)
		if err != nil {
			return err
		}
		ledger, exists, err := s.repo.FindLedger(txCtx, userID, request)
		if err != nil {
			return err
		}
		if exists {
			if ledger.VideoID != published.ID || ledger.CoinCount != count {
				return httptransport.ErrInvalidParams
			}
			result = coinResponse{CoinCount: row.CoinCount, AddedCoins: ledger.CoinCount, Balance: ledger.BalanceAfter}
			return nil
		}
		if row.CoinCount+count > 2 {
			return httptransport.ErrCoinLimitReached
		}

		// 2. 同事务扣币、记流水、更新累计投币数并写入统计 Outbox。
		result.Balance, err = s.debit(txCtx, userID, published.ID, count, request)
		if err != nil {
			return err
		}
		row.CoinCount += count
		result.CoinCount, result.AddedCoins = row.CoinCount, count
		if err := s.repo.SaveCoinCount(txCtx, s.ids.Next(), userID, published.ID, row.CoinCount); err != nil {
			return err
		}
		debited = true
		return s.delta(txCtx, published.ID, 0, count, 0, 0)
	})
	// 旧请求的回执包含原投币量，只有本次扣款才记录行为。
	if err == nil && debited {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorCoin)
	}
	return result, err
}

// debit 在当前事务内扣减用户硬币余额并写入对应的投币流水记录。
func (s *Service) debit(ctx context.Context, userID, videoID int64, count int, request string) (int, error) {
	balance, err := s.users.ChangeCoins(ctx, userID, -count)
	if err != nil {
		return balance, err
	}
	if err := s.repo.InsertLedger(ctx, s.ids.Next(), userID, videoID, request, count, balance); err != nil {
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
	err = s.writeInteraction(ctx, func(txCtx context.Context) error {
		if published.AuthorID != userID {
			if err := s.users.LockForUpdate(txCtx, userID); err != nil {
				return err
			}
		}
		row, err := s.repo.FindInteraction(txCtx, userID, published.ID)
		if err != nil {
			return err
		}
		folders, err := s.favoriteForTriple(txCtx, userID, published.ID)
		if err != nil {
			return err
		}
		result.FolderIDs, result.FavoriteDelta = folders.FolderIDs, folders.Delta
		// 自己的视频和余额不足只跳过投币，赞与藏仍提交。
		if err := s.coinForTriple(txCtx, userID, published, request, &row, &result); err != nil {
			return err
		}
		if result.AddedCoins > 0 {
			if err := s.repo.SaveCoinCount(txCtx, s.ids.Next(), userID, published.ID, result.CoinCount); err != nil {
				return err
			}
		}
		return s.delta(txCtx, published.ID, 0, result.AddedCoins, result.FavoriteDelta, 0)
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

// coinForTriple 执行一键三连中的补足投币子步骤，自投或余额不足时优雅跳过并记录原因。
func (s *Service) coinForTriple(ctx context.Context, userID int64, published video.PublishedVideo, request string, row *interactionRow, result *tripleResponse) error {
	ledger, exists, err := s.repo.FindLedger(ctx, userID, request)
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
