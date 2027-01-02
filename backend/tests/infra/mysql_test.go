package infra_test

import (
	"context"
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"unicode"

	gomysql "github.com/go-sql-driver/mysql"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/migrations"
	"simple_bilibili/backend/tests/testutil"
)

// TestMigrateIntegration 验证全量 SQL 迁移并发幂等性、中文列注释规范及回滚脚本完整性。
func TestMigrateIntegration(t *testing.T) {
	addr := os.Getenv("BILIBILI_MIGRATION_TEST_MYSQL_ADDR")
	if addr == "" {
		t.Skip("设置 BILIBILI_MIGRATION_TEST_MYSQL_ADDR，并提供空的 MySQL 测试数据库")
	}
	cfg := config.MySQL{
		Addr:            addr,
		User:            os.Getenv("BILIBILI_MIGRATION_TEST_MYSQL_USER"),
		Password:        os.Getenv("BILIBILI_MIGRATION_TEST_MYSQL_PASSWORD"),
		Database:        os.Getenv("BILIBILI_MIGRATION_TEST_MYSQL_DATABASE"),
		ConnectTimeout:  5 * time.Second,
		MaxOpenConns:    4,
		MaxIdleConns:    6,
		ConnMaxLifetime: 15 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
	}
	if !strings.HasSuffix(cfg.Database, "_test") {
		t.Fatal("迁移测试要求数据库名称以 _test 结尾")
	}
	db, err := mysql.Connect(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var connections []*sql.Conn
	for range cfg.MaxOpenConns {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		connections = append(connections, conn)
	}
	for _, conn := range connections {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if stats := db.Stats(); stats.MaxOpenConnections != 4 || stats.Idle != 4 || stats.InUse != 0 {
		t.Fatalf("连接池上限或空闲连接数不符 %+v", stats)
	}
	var initial int
	if err := db.GetContext(t.Context(), &initial, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE()"); err != nil {
		t.Fatal(err)
	}
	if initial != 0 {
		t.Fatal("迁移测试要求初始数据库为空")
	}
	tables := []string{
		"category", "coin_ledger", "comment", "comment_reaction", "comment_stat_outbox", "danmaku", "danmaku_stat_outbox", "dynamic_inbox", "dynamic_post",
		"favorite_folder", "favorite_item", "home_banner", "interaction_stat_outbox", "like_record", "like_stat", "like_stat_event", "notification", "private_conversation", "private_message", "schema_migrations", "social_outbox", "social_video_publication", "tag", "upload_task",
		"user", "user_checkin", "user_follow", "user_video_behavior", "video", "video_interaction", "video_part", "video_stat",
		"video_stat_event", "video_tag", "watch_history",
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		quoted := make([]string, len(tables))
		for i, table := range tables {
			quoted[i] = "`" + table + "`"
		}
		if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+strings.Join(quoted, ", ")); err != nil {
			t.Error(err)
		}
	})

	scripts, err := fs.Glob(migrations.FS, "*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	previous := fstest.MapFS{}
	for _, name := range scripts {
		if name == "0012_decayed_hot_ranking.up.sql" || name == "0013_dynamic_inbox_metadata.up.sql" || name == "0014_upload_status.up.sql" {
			continue
		}
		content, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		previous[name] = &fstest.MapFile{Data: content}
	}
	if err := mysql.Migrate(t.Context(), cfg, previous); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "INSERT INTO video_stat (video_id,play_count,like_count,hot_score) VALUES (1,23,7,8.5)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(),
		"INSERT INTO dynamic_post (id,user_id,dynamic_type,video_id,content,created_at) VALUES (101,10,1,201,NULL,'2026-01-01 00:00:00'),(102,11,2,NULL,'图文','2026-01-01 00:01:00')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(),
		"INSERT INTO dynamic_inbox (receiver_id,dynamic_id,published_at) VALUES (20,101,'2026-01-01 00:00:00'),(20,102,'2026-01-01 00:01:00')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "INSERT INTO upload_task (id,user_id,file_hash,file_name,file_size,object_key) VALUES (1,1,'abc','input.mp4',100,'raw/input.mp4')"); err != nil {
		t.Fatal(err)
	}

	results := make(chan error, 2)
	for range 2 {
		go func() { results <- mysql.Migrate(t.Context(), cfg, migrations.FS) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var uploadStatus int
	if err := db.GetContext(t.Context(), &uploadStatus, "SELECT status FROM upload_task WHERE id=1"); err != nil || uploadStatus != 0 {
		t.Fatalf("升级后旧任务的状态为 %d，错误 %v", uploadStatus, err)
	}
	var preserved bool
	if err := db.GetContext(t.Context(), &preserved, "SELECT EXISTS(SELECT 1 FROM video_stat WHERE video_id = 1 AND play_count = 23 AND like_count = 7 AND hot_score = 0)"); err != nil || !preserved {
		t.Fatalf("热榜升级后统计保留且旧分清零的结果为 %t，错误 %v", preserved, err)
	}
	var backfilled int
	if err := db.GetContext(t.Context(), &backfilled,
		"SELECT COUNT(*) FROM dynamic_inbox WHERE (receiver_id = 20 AND dynamic_id = 101 AND author_id = 10 AND dynamic_type = 1 AND video_id = 201) OR (receiver_id = 20 AND dynamic_id = 102 AND author_id = 11 AND dynamic_type = 2 AND video_id IS NULL)"); err != nil || backfilled != 2 {
		t.Fatalf("收件箱元数据回填匹配 %d 条，错误 %v", backfilled, err)
	}

	var names []string
	if err := db.SelectContext(t.Context(), &names, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, tables) {
		t.Fatalf("迁移生成的表为 %v，期望 %v", names, tables)
	}
	var comments []string
	if err := db.SelectContext(t.Context(), &comments, "SELECT COLUMN_COMMENT FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"); err != nil {
		t.Fatal(err)
	}
	if len(comments) != 241 {
		t.Fatalf("迁移生成了 %d 个字段，期望 241 个", len(comments))
	}
	for _, comment := range comments {
		if !strings.ContainsFunc(comment, func(r rune) bool { return unicode.Is(unicode.Han, r) }) {
			t.Fatalf("字段缺少中文说明: %q", comment)
		}
	}

	var applied []string
	if err := db.SelectContext(t.Context(), &applied, "SELECT version FROM schema_migrations"); err != nil {
		t.Fatal(err)
	}
	slices.Sort(scripts)
	versions := scripts
	if !slices.Equal(applied, versions) {
		t.Fatalf("迁移版本为 %v", applied)
	}
	if err := mysql.Migrate(t.Context(), cfg, migrations.FS); err != nil {
		t.Fatalf("重复迁移: %v", err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "0003_later.up.sql"), []byte("INSERT INTO schema_migrations (version) VALUES ('later');"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "0002_invalid.up.sql"), []byte("CREATE TABL invalid_syntax;"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mysql.Migrate(t.Context(), cfg, os.DirFS(dir)); err == nil || !strings.Contains(err.Error(), "0002_invalid.up.sql") {
		t.Fatalf("非法迁移 SQL 返回 %v", err)
	}
	if err := db.SelectContext(t.Context(), &applied, "SELECT version FROM schema_migrations"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(applied, versions) {
		t.Fatalf("失败后迁移版本为 %v", applied)
	}
	if _, err := db.ExecContext(t.Context(), "SELECT 1; SELECT 2"); err == nil {
		t.Fatal("普通 MySQL 连接应拒绝多语句执行")
	}

	dsn := gomysql.NewConfig()
	dsn.User = cfg.User
	dsn.Passwd = cfg.Password
	dsn.Net = "tcp"
	dsn.Addr = cfg.Addr
	dsn.DBName = cfg.Database
	dsn.ParseTime = true
	dsn.Loc = time.UTC
	dsn.Timeout = cfg.ConnectTimeout
	dsn.MultiStatements = true
	rollback, err := sql.Open("mysql", dsn.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer rollback.Close()
	migrationsDir := filepath.Join(testutil.BackendRoot(t), "migrations")
	for _, name := range []string{"0015_unified_like_system.down.sql", "0013_dynamic_inbox_metadata.down.sql", "0012_decayed_hot_ranking.down.sql", "0011_private_messages.down.sql", "0010_video_scheduled_publication.down.sql", "0008_social_outbox.down.sql"} {
		script, err := os.ReadFile(filepath.Join(migrationsDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rollback.ExecContext(t.Context(), string(script)); err != nil {
			t.Fatalf("执行 %s: %v", name, err)
		}
	}
	for _, query := range []string{
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ('like_record', 'like_stat', 'like_stat_event', 'social_outbox', 'social_video_publication', 'private_conversation', 'private_message')",
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'video' AND COLUMN_NAME = 'scheduled_publish_at'",
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'dynamic_inbox' AND COLUMN_NAME IN ('author_id', 'dynamic_type', 'video_id')",
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME IN ('idx_notification_receiver_time', 'idx_dynamic_inbox_post')",
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = DATABASE()",
	} {
		var count int
		if err := db.GetContext(t.Context(), &count, query); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("回退验证查询 %q 返回 %d", query, count)
		}
	}
}
