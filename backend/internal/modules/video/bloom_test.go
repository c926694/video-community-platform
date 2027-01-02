package video

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/internal/modules/user"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/migrations"
)

// TestBloomPositions 验证探测位置确定、区分大小写且不覆盖位图头部。
func TestBloomPositions(t *testing.T) {
	a := bloomPositions(nil, "BV123ab")
	if len(a) != bloomProbes || !slices.Equal(a, bloomPositions(nil, "BV123ab")) || slices.Equal(a, bloomPositions(nil, "BV123AB")) {
		t.Fatal(a)
	}
	for i, v := range a {
		p := v.(uint64)
		if p < bloomHeader*8 || p >= bloomBytes*8 || slices.Contains(a[:i], v) {
			t.Fatal(a)
		}
	}
}

// TestDetailOriginLimit 验证回源限流等待可以取消。
func TestDetailOriginLimit(t *testing.T) {
	s := &Service{detailOrigins: make(chan struct{}, 1)}
	if err := s.acquireDetailOrigin(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.acquireDetailOrigin(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// TestBloomIntegration 验证防穿透、双写切换、导入恢复及作者预览。
func TestBloomIntegration(t *testing.T) {
	addr, redisAddr := os.Getenv("BLOOM_TEST_MYSQL_ADDR"), os.Getenv("BLOOM_TEST_REDIS_ADDR")
	if addr == "" || redisAddr == "" {
		t.Skip("需要独立 MySQL bloom_test 和空 Redis DB 15")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.MySQL{Addr: addr, User: "root", Password: os.Getenv("BLOOM_TEST_MYSQL_PASSWORD"), Database: "bloom_test", ConnectTimeout: 5 * time.Second, MaxOpenConns: 4, MaxIdleConns: 4}
	must(mysql.Migrate(ctx, cfg, migrations.FS))
	db, err := mysql.Connect(ctx, cfg)
	must(err)
	defer db.Close()
	client := redis.NewClient(&redis.Options{Addr: redisAddr, DB: 15})
	defer client.Close()
	n, err := client.DBSize(ctx).Result()
	must(err)
	var rows int
	must(db.GetContext(ctx, &rows, "SELECT COUNT(*) FROM video"))
	if n != 0 || rows != 0 {
		t.Fatal("需要独立空测试库")
	}
	keys := []string{bloomLive, bloomNext, detailCacheKey("BVprivate"), detailCacheKey("BVpublic")}
	defer func() { must(client.Del(t.Context(), keys...).Err()) }()
	db.MustExec("INSERT INTO user(id,username,nickname,password_hash) VALUES (1,'bloom','test','x')")
	defer db.Exec("DELETE FROM user WHERE id=1")
	defer db.Exec("DELETE FROM video WHERE author_id=1")
	db.MustExec("INSERT INTO video(id,bv_id,author_id,title,status) VALUES (1,'BVpublic',1,'public',3),(2,'BVprivate',1,'private',1)")
	repo := NewRepository(db)
	bloom := NewBloomStore(client)
	users := user.NewService(user.NewRepository(db), user.NewSessionStore(client), user.NewCheckinStore(client), nil, nil, nil, slog.Default())
	svc := NewService(repo, bloom, NewHotRankStore(client), client, users, nil, nil, nil, nil, slog.Default(), nil, nil)
	if bloom.DefinitelyMissing(ctx, "BVpublic") {
		t.Fatal("未构建时误拦")
	}
	// 预先准备同一批不同的编号，用单连接会话统计真实 SELECT 次数。
	var invalid []string
	for i := range 200 {
		code := fmt.Sprintf("BVinvalid%d", i)
		invalid = append(invalid, code)
		keys = append(keys, detailCacheKey(code))
	}
	measure := func() int {
		db.SetMaxOpenConns(1)
		defer db.SetMaxOpenConns(4)
		selects := func() int {
			var k string
			var v int
			must(db.QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Com_select'").Scan(&k, &v))
			return v
		}
		before := selects()
		for i, code := range invalid {
			if _, err := svc.DetailByCode(ctx, code, int64(i%2)); err != httptransport.ErrVideoNotFound {
				t.Fatalf("无效编号 %q: %v", code, err)
			}
		}
		return selects() - before
	}
	before := measure()
	must(client.Del(ctx, keys[4:]...).Err())
	must(svc.rebuildBloom(ctx))
	after := measure()
	t.Logf("%d distinct invalid BV codes, SELECT before=%d after=%d", len(invalid), before, after)
	if before < 200 || after != 0 {
		t.Fatalf("异常回源次数 %d -> %d", before, after)
	}
	if n, err := client.Exists(ctx, keys[4:]...).Result(); err != nil || n != 0 {
		t.Fatal("无效编号污染空缓存", n, err)
	}
	if _, err := svc.DetailByCode(ctx, "BVprivate", 0); err != httptransport.ErrVideoNotFound {
		t.Fatal(err)
	}
	if _, err := svc.DetailByCode(ctx, "BVprivate", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DetailByCode(ctx, "BVprivate", 2); err != httptransport.ErrVideoNotFound {
		t.Fatal("越权", err)
	}
	if _, err := svc.DetailByCode(ctx, "BVpublic", 0); err != nil {
		t.Fatal(err)
	}
	// 开始新版本，构建中登记的编号必须同时进入两个版本。
	// 即使过滤器失效，已命中的缓存结果也不需要数据库。
	cachedOnly := NewService(NewRepository(nil), NewBloomStore(client), NewHotRankStore(client), client, nil, nil, nil, nil, nil, slog.Default(), nil, nil)
	if _, err := cachedOnly.DetailByCode(ctx, "BVpublic", 0); err != nil {
		t.Fatal(err)
	}
	must(client.Expire(ctx, bloomLive, 10*time.Minute).Err())
	must(svc.rebuildBloom(ctx))
	if ttl := client.TTL(ctx, bloomLive).Val(); ttl > 10*time.Minute || ttl <= 0 {
		t.Fatal("健康位图不应周期性重建", ttl)
	}
	token := "1234567890abcdef"
	must(bloom.RunOwned(ctx, "rebuild", bloomBytes, token))
	if got, err := bloom.RunOp(ctx, "rebuild", bloomBytes, "aaaaaaaaaaaaaaaa"); err != nil || got != 0 {
		t.Fatal("竞争者覆盖了租约", got, err)
	}
	if bloom.RunOwned(ctx, "publish", bloomBytes, "aaaaaaaaaaaaaaaa") == nil {
		t.Fatal("错误令牌发布")
	}
	row := video{ID: 3, BVID: "BVnew", Title: "new", AuthorID: 1, CreatedAt: time.Now()}
	finish := func(context.Context) error { return nil }
	must(svc.createRegistered(ctx, row, finish))
	if bloom.DefinitelyMissing(ctx, row.BVID) {
		t.Fatal("旧版本漏登")
	}
	for _, code := range []string{"BVpublic", "BVprivate"} {
		must(bloom.RunOwned(ctx, bloomPositions([]any{"batch", bloomBytes, token}, code)...))
	}
	must(bloom.RunOwned(ctx, "publish", bloomBytes, token))
	if bloom.DefinitelyMissing(ctx, row.BVID) {
		t.Fatal("新版本漏登")
	}
	// 回滚不会产生可见数据；Bloom 误判只会触发数据库核验。
	row.ID = 4
	row.BVID = "BVrollback"
	rollback := errors.New("rollback")
	if err := svc.createRegistered(ctx, row, func(context.Context) error { return rollback }); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	keys = append(keys, detailCacheKey(row.BVID))
	if _, err := svc.DetailByCode(ctx, row.BVID, 0); err != httptransport.ErrVideoNotFound {
		t.Fatal(err)
	}
	// 过期快照、键丢失、Redis 不可用时不能把合法编号判为不存在。
	must(client.SetRange(ctx, bloomLive, 0, "invalid-run-id").Err())
	if bloom.DefinitelyMissing(ctx, "BVinvalid0") {
		t.Fatal("使用了旧快照")
	}
	must(client.Del(ctx, bloomLive, detailCacheKey("BVpublic")).Err())
	if bloom.DefinitelyMissing(ctx, "BVpublic") {
		t.Fatal("缺键误拦")
	}
	// 在首轮登记后但事务提交前开始重建。扫描必须等待在途插入，并覆盖跨页数据。
	db.MustExec("INSERT INTO video(id,bv_id,author_id,title,status) WITH RECURSIVE ids(n) AS (SELECT 10 UNION ALL SELECT n+1 FROM ids WHERE n<300) SELECT n,CONCAT('BVseed',n),1,'batch',3 FROM ids")
	finished := make(chan error, 1)
	row.ID = 5
	row.BVID = "BVinflight"
	must(svc.createRegistered(ctx, row, func(txCtx context.Context) error {
		go func() { finished <- svc.rebuildBloom(ctx) }()
		for {
			select {
			case err := <-finished:
				return fmt.Errorf("重建提前完成: %v", err)
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
				if client.Exists(ctx, bloomNext).Val() == 1 {
					// 保持 INSERT 未提交直到构建等待窗口结束，检验锁定读不会跳过在途稿件。
					select {
					case err := <-finished:
						return fmt.Errorf("在途稿件提交前索引已发布: %v", err)
					case <-time.After(registrationWindow + 100*time.Millisecond):
						return nil
					}
				}
			}
		}
	}))
	must(<-finished)
	for _, code := range []string{"BVinflight", "BVseed10", "BVseed300"} {
		if bloom.DefinitelyMissing(ctx, code) {
			t.Fatalf("漏登 %s", code)
		}
	}
	// 已提交的直写数据可在不停用有效位图的情况下全量补入。
	db.MustExec("INSERT INTO video(id,bv_id,author_id,title,status) VALUES (7,'BVbatch',1,'batch',3)")
	must(svc.RebuildDetailBloom(ctx))
	if bloom.DefinitelyMissing(ctx, "BVbatch") {
		t.Fatal("主动重建漏掉已导入视频")
	}
	// 直接导入先提交，确认操作方能补登记，不给普通请求增加 SQL。
	db.MustExec("INSERT INTO video(id,bv_id,author_id,title,status) VALUES (6,'BVimport',1,'import',3)")
	must(svc.RegisterImportedCodes(ctx, "BVimport"))
	if bloom.DefinitelyMissing(ctx, "BVimport") {
		t.Fatal("导入编号登记失败")
	}
	row.ID = 4
	row.BVID = "BVrollback"
	if bloom.DefinitelyMissing(ctx, "BVnew") || !bloom.DefinitelyMissing(ctx, "BVinvalid0") {
		t.Fatal("重建错误")
	}
	closed := redis.NewClient(&redis.Options{Addr: redisAddr, DB: 15})
	must(closed.Close())
	fallback := NewService(NewRepository(db), NewBloomStore(closed), NewHotRankStore(closed), closed, users, nil, nil, nil, nil, slog.Default(), nil, nil)
	if _, err := fallback.DetailByCode(ctx, "BVpublic", 0); err != nil {
		t.Fatal(err)
	}
	if err := fallback.createRegistered(ctx, row, finish); err == nil {
		t.Fatal("登记失败应回滚")
	}
	must(db.GetContext(ctx, &rows, "SELECT COUNT(*) FROM video WHERE id=4"))
	if rows != 0 {
		t.Fatal("登记失败后稿件仍可见")
	}
}
