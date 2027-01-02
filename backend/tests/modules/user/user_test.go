package user_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"simple_bilibili/backend/internal/pkg/jwt"
	"simple_bilibili/backend/tests/testutil"
)

// TestUserAuthenticationAndCheckinIntegration 端到端验证用户认证、资料管理、双 Token 轮换、限流以及每日签到闭环。
func TestUserAuthenticationAndCheckinIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_USER_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_USER_INTEGRATION=1，并使用 BILIBILI_USER_TEST_* 指定 MySQL 测试数据库、Redis 和 MinIO")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-user-test", true)
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err != nil {
		t.Fatal(err)
	}
	base := "2001:db8:" + hex.EncodeToString(seed[:2]) + ":" + hex.EncodeToString(seed[2:4])
	env := testutil.StartHTTPApp(t, cfg, base+"::1")
	main := env.Client
	duplicate := main.WithIP(base + "::2")
	limited := main.WithIP(base + "::3")
	acceptedNames := main.WithIP(base + "::4")
	rejectedNames := main.WithIP(base + "::5")
	checkinClient := main.WithIP(base + "::6")

	prefix := "it_" + hex.EncodeToString(seed[:])
	primaryPhone := fmt.Sprintf("13%09d", mathrand.Uint64N(1_000_000_000))
	secondaryPhone := "14" + primaryPhone[2:]
	primaryName, secondaryName, optionalName := prefix+"_one", primaryPhone, prefix+"_optional"

	var testUserIDs []string
	var redisKeys []string
	for _, ip := range []string{main.IP, duplicate.IP, limited.IP, acceptedNames.IP, rejectedNames.IP, checkinClient.IP} {
		redisKeys = append(redisKeys, "rate:auth:register:"+ip, "rate:auth:login:"+ip)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range testUserIDs {
			env.CleanCheckin(t, ctx, id)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM upload_task WHERE user_id = ?", id); err != nil {
				t.Error(err)
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id); err != nil {
				t.Error(err)
			}
		}
		if err := env.Redis.Del(ctx, redisKeys...).Err(); err != nil {
			t.Error(err)
		}
	})

	revocationKey := func(token string) string {
		t.Helper()
		claim, err := env.Tokens.Parse(token, jwt.Access)
		if err != nil {
			t.Fatal(err)
		}
		key := "user:access:revoked:" + claim.ID
		redisKeys = append(redisKeys, key)
		return key
	}
	trackUser := func(id string) {
		testUserIDs = append(testUserIDs, id)
		redisKeys = append(redisKeys, "user:refresh:"+id)
	}

	primaryEmail, secondaryEmail := primaryName+"@example.test", secondaryName+"@example.test"
	initialPassword, secondaryPassword := "1", "another-password"
	longPassword := strings.Repeat("密码-", 256)
	primary := map[string]string{"username": primaryName, "password": initialPassword, "email": primaryEmail, "phone": primaryPhone}
	secondary := map[string]string{"username": secondaryName, "password": secondaryPassword, "email": secondaryEmail, "phone": secondaryPhone}

	main.Call(t, http.MethodGet, "/healthz", "", nil, 0, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{"username": "!"}, 10001, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{"username": primaryName, "password": ""}, 10001, nil)

	var first, second, optional struct {
		testutil.Tokens
		User testutil.Profile `json:"user"` // 注册返回的用户资料
	}
	main.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", primary, 0, &first)
	trackUser(first.User.ID)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", secondary, 0, &second)
	trackUser(second.User.ID)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
		"username": optionalName, "password": longPassword, "email": "", "phone": "",
	}, 0, &optional)
	trackUser(optional.User.ID)
	if optional.User.Email != nil || optional.User.Phone != nil {
		t.Fatal("未绑定的联系方式应为空")
	}

	parsedID, err := strconv.ParseInt(first.User.ID, 10, 64)
	if err != nil || parsedID <= 1<<53 || first.User.Username != primaryName || first.User.Nickname != primaryName ||
		first.User.CoinBalance != 10 || first.User.Email == nil || *first.User.Email != primaryEmail ||
		first.User.Phone == nil || *first.User.Phone != primaryPhone || first.User.AvatarURL != testutil.DefaultAvatar {
		t.Fatalf("注册后的用户资料不符: %+v", first.User)
	}
	if _, err := time.Parse(time.RFC3339, first.User.CreatedAt); err != nil {
		t.Fatal(err)
	}
	if first.AccessExpiresIn != int64(cfg.JWT.AccessTTL/time.Second) || first.RefreshExpiresIn != int64(cfg.JWT.RefreshTTL/time.Second) {
		t.Fatal("凭证时效与配置不符")
	}
	refreshClaim, err := env.Tokens.Parse(first.Refresh, jwt.Refresh)
	if err != nil || refreshClaim.UserID != parsedID {
		t.Fatalf("刷新凭证声明不符: %v", err)
	}
	expiry, err := env.Redis.ZScore(t.Context(), "user:refresh:"+first.User.ID, refreshClaim.ID).Result()
	if err != nil || expiry != float64(refreshClaim.ExpiresAt.Unix()) {
		t.Fatalf("Redis 未记录正确的刷新会话期限: %v", err)
	}

	duplicate.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", primary, 11001, nil)
	duplicate.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
		"username": prefix + "_free", "password": initialPassword, "email": primaryEmail,
	}, 11002, nil)
	duplicate.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
		"username": prefix + "_free", "password": initialPassword, "phone": primaryPhone,
	}, 11003, nil)

	var logins []testutil.Tokens
	for i, account := range []string{primaryName, primaryEmail, primaryPhone} {
		var login struct {
			testutil.Tokens
			User          testutil.Profile `json:"user"`            // 登录返回的用户资料
			JustCheckedIn *bool            `json:"just_checked_in"` // 本次登录是否触发今日首次签到
		}
		main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": account, "password": initialPassword}, 0, &login)
		if login.User.ID != first.User.ID {
			t.Fatal("登录返回了其他用户")
		}
		if login.JustCheckedIn == nil || *login.JustCheckedIn != (i == 0) || login.User.CoinBalance != 11 {
			t.Fatalf("登录是否首次签到为 %v，硬币余额为 %d", login.JustCheckedIn, login.User.CoinBalance)
		}
		logins = append(logins, login.Tokens)
	}
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": primaryName, "password": "incorrect"}, 11004, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": primaryName, "password": ""}, 10001, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": optionalName, "password": longPassword}, 0, nil)
	if _, err := env.DB.ExecContext(t.Context(), "UPDATE user SET status = 2 WHERE id = ?", second.User.ID); err != nil {
		t.Fatal(err)
	}
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": secondaryName, "password": secondaryPassword}, 11005, nil)

	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", "", nil, 10002, nil)
	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", first.Refresh, nil, 10002, nil)
	var me testutil.Profile
	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", first.Access, nil, 0, &me)
	if me.ID != first.User.ID || me.Username != primaryName || me.AvatarURL != testutil.DefaultAvatar {
		t.Fatalf("个人资料不符: %+v", me)
	}
	var public map[string]any
	main.Call(t, http.MethodGet, testutil.UsersURL+"/"+first.User.ID, "", nil, 0, &public)
	for _, field := range []string{"id", "nickname", "avatar_url", "bio", "follower_count", "following_count", "created_at"} {
		if _, ok := public[field]; !ok {
			t.Errorf("公开主页缺少 %s", field)
		}
	}
	if len(public) != 7 || public["id"] != first.User.ID {
		t.Fatalf("公开主页字段不符: %v", public)
	}
	main.Call(t, http.MethodGet, testutil.UsersURL+"/invalid", "", nil, 10001, nil)
	main.Call(t, http.MethodGet, testutil.UsersURL+"/"+strconv.FormatInt(math.MaxInt64, 10), "", nil, 11006, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me", first.Access, map[string]string{"nickname": "新昵称", "avatar_url": "ftp://site/image"}, 10001, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me", first.Access, map[string]string{"nickname": "新昵称", "email": secondaryEmail}, 11002, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me", first.Access, map[string]string{"nickname": "新昵称", "phone": secondaryPhone}, 11003, nil)
	var updated map[string]any
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me", first.Access, map[string]string{
		"nickname": "新昵称", "bio": "新简介", "avatar_url": "/avatars/test", "email": "", "phone": "",
	}, 0, &updated)
	if updated["nickname"] != "新昵称" || updated["bio"] != "新简介" || updated["avatar_url"] != "/avatars/test" {
		t.Fatalf("更新后的个人资料不符: %v", updated)
	}
	for _, field := range []string{"email", "phone"} {
		if value, ok := updated[field]; !ok || value != nil {
			t.Fatalf("%s 应为 JSON null", field)
		}
	}
	var reset testutil.Profile
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me", first.Access, map[string]string{
		"nickname": "新昵称", "avatar_url": "",
	}, 0, &reset)
	if reset.AvatarURL != testutil.DefaultAvatar {
		t.Fatalf("清空头像后返回 %q，期望 %q", reset.AvatarURL, testutil.DefaultAvatar)
	}

	var rotated testutil.Tokens
	main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(first.Refresh), 0, &rotated)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(first.Refresh), 11008, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(first.Access), 11008, nil)
	concurrent := main.RotateConcurrently(t, rotated.Refresh)

	concurrentKey := revocationKey(concurrent.Access)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/logout", concurrent.Access, refreshBody(concurrent.Refresh), 0, nil)
	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", concurrent.Access, nil, 10002, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(concurrent.Refresh), 11008, nil)
	ttl, err := env.Redis.PTTL(t.Context(), concurrentKey).Result()
	if err != nil || ttl <= 0 || ttl > cfg.JWT.AccessTTL {
		t.Fatalf("访问凭证撤销标记的期限不符: %v，%v", ttl, err)
	}

	revocationKey(logins[0].Access)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/logout", logins[0].Access, refreshBody(second.Refresh), 0, nil)
	var secondRotated testutil.Tokens
	main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(second.Refresh), 0, &secondRotated)
	revocationKey(logins[1].Access)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/logout", logins[1].Access, map[string]string{}, 0, nil)
	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", logins[1].Access, nil, 10002, nil)

	revocationKey(first.Access)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me/password", first.Access, map[string]string{
		"old_password": initialPassword, "new_password": "",
	}, 10001, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me/password", first.Access, map[string]string{
		"old_password": initialPassword, "new_password": initialPassword,
	}, 10001, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me/password", first.Access, map[string]string{
		"old_password": "incorrect", "new_password": longPassword,
	}, 11007, nil)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me/password", first.Access, map[string]string{
		"old_password": initialPassword, "new_password": longPassword,
	}, 0, nil)
	main.Call(t, http.MethodGet, testutil.UsersURL+"/me", first.Access, nil, 10002, nil)
	for _, login := range logins {
		main.Call(t, http.MethodPost, testutil.AuthURL+"/refresh", "", refreshBody(login.Refresh), 11008, nil)
	}
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": primaryName, "password": initialPassword}, 11004, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": primaryName, "password": longPassword}, 0, nil)

	revocationKey(optional.Access)
	main.Call(t, http.MethodPut, testutil.UsersURL+"/me/password", optional.Access, map[string]string{
		"old_password": longPassword, "new_password": "123",
	}, 0, nil)
	main.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{"account": optionalName, "password": "123"}, 0, nil)

	for _, path := range []struct {
		url   string
		limit int
	}{{testutil.AuthURL + "/register", 5}, {testutil.AuthURL + "/login", 20}} {
		for range path.limit {
			limited.Call(t, http.MethodPost, path.url, "", map[string]string{}, 10001, nil)
		}
		limited.Call(t, http.MethodPost, path.url, "", map[string]string{}, 10005, nil)
	}

	t.Run("用户名与昵称边界", func(t *testing.T) {
		verifyRegistrationNames(t, acceptedNames, rejectedNames, trackUser)
	})

	t.Run("每日并发自动签到与位图回填", func(t *testing.T) {
		shanghai, err := time.LoadLocation("Asia/Shanghai")
		if err != nil {
			t.Fatal(err)
		}
		mixedTokens, mixedUser := checkinClient.Register(t, prefix+"_chk_mix", "1", "")
		trackUser(mixedUser.ID)
		statusTokens, statusUser := checkinClient.Register(t, prefix+"_chk_stat", "1", "")
		trackUser(statusUser.ID)
		verifyDailyCheckin(t, checkinClient, env, mixedTokens.Access, mixedUser.ID, shanghai, true)
		verifyDailyCheckin(t, checkinClient, env, statusTokens.Access, statusUser.ID, shanghai, false)
	})
}

// verifyRegistrationNames 验证用户名与昵称在多字节字符、空白裁剪、长度边界与重复冲突场景下的接口表现。
func verifyRegistrationNames(t *testing.T, accepted, rejected testutil.Client, trackUser func(string)) {
	t.Helper()
	const password = "1"
	atLimit := strings.Repeat("界", 63) + "🚀"
	for _, tc := range []struct {
		input    string
		username string
		nickname string
	}{
		{input: "测", username: "测"},
		{input: "\t小电视!@#\u3000", username: "小电视!@#"},
		{input: atLimit, username: atLimit},
		{input: "任意 用户名🌟", username: "任意 用户名🌟", nickname: atLimit},
	} {
		t.Run(tc.username, func(t *testing.T) {
			wantNickname := tc.nickname
			if wantNickname == "" {
				wantNickname = tc.username
			}
			var registered struct {
				User testutil.Profile `json:"user"` // 注册返回资料
			}
			accepted.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
				"username": tc.input, "nickname": tc.nickname, "password": password,
			}, 0, &registered)
			trackUser(registered.User.ID)
			if registered.User.Username != tc.username || registered.User.Nickname != wantNickname {
				t.Fatalf("注册返回的用户名或昵称不符: %+v", registered.User)
			}
			var login testutil.Tokens
			accepted.Call(t, http.MethodPost, testutil.AuthURL+"/login", "", map[string]string{
				"account": tc.input, "password": password,
			}, 0, &login)
			var profile testutil.Profile
			accepted.Call(t, http.MethodGet, testutil.UsersURL+"/me", login.Access, nil, 0, &profile)
			if profile.ID != registered.User.ID || profile.Username != tc.username || profile.Nickname != wantNickname {
				t.Fatalf("登录后读取的资料不符: %+v", profile)
			}
			if tc.username == atLimit {
				accepted.Call(t, http.MethodPut, testutil.UsersURL+"/me", login.Access, map[string]string{
					"nickname": atLimit,
				}, 0, &profile)
				if profile.Nickname != atLimit {
					t.Fatalf("更新后昵称不符: %q", profile.Nickname)
				}
			}
		})
	}
	accepted.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
		"username": "\u3000测 ", "password": password,
	}, 11001, nil)
	for _, username := range []string{"", "\t\u3000", atLimit + "界"} {
		rejected.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
			"username": username, "password": password,
		}, 10001, nil)
	}
	rejected.Call(t, http.MethodPost, testutil.AuthURL+"/register", "", map[string]string{
		"username": "昵称超长校验", "nickname": atLimit + "界", "password": password,
	}, 10001, nil)
}

// verifyDailyCheckin 并发验证自动签到去重、硬币单次入账、Redis 月位图回填与 POST 兼容接口。
func verifyDailyCheckin(t *testing.T, c testutil.Client, env *testutil.Env, access, userID string, zone *time.Location, includeProfile bool) {
	t.Helper()
	const path = "/api/v1/users/me/checkin"
	type status struct {
		Today         bool   `json:"checked_in_today"` // 今日是否已签到
		JustCheckedIn bool   `json:"just_checked_in"`  // 本次请求是否首次完成签到
		Month         string `json:"month"`            // 当前月份
		Dates         []int  `json:"checked_dates"`    // 本月已签到的日期列表
		Streak        int    `json:"streak_days"`      // 连续签到天数
		Balance       int    `json:"coin_balance"`     // 签到后的硬币余额
	}
	type response struct {
		envelope testutil.Envelope
		err      error
	}
	results := make(chan response, 4)
	start := make(chan struct{})
	for index := range 4 {
		go func(i int) {
			requestPath := path
			if includeProfile && i%2 == 0 {
				requestPath = testutil.UsersURL + "/me"
			}
			<-start
			envelope, err := c.Request(t.Context(), http.MethodGet, requestPath, access, nil)
			results <- response{envelope, err}
		}(index)
	}
	close(start)
	just := 0
	for range 4 {
		result := <-results
		if result.err != nil || result.envelope.Code != 0 {
			t.Fatalf("并发自动签到返回错误码 %d，错误 %v", result.envelope.Code, result.err)
		}
		var data status
		if err := json.Unmarshal(result.envelope.Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.Balance != 11 {
			t.Fatalf("并发请求返回硬币余额 %d，期望 11", data.Balance)
		}
		if data.JustCheckedIn {
			just++
		}
	}
	if just > 1 || (!includeProfile && just != 1) {
		t.Fatalf("并发签到返回了 %d 次本次签到", just)
	}
	var count int64
	if err := env.DB.GetContext(t.Context(), &count, "SELECT COUNT(*) FROM user_checkin WHERE user_id = ?", userID); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("并发请求产生了 %d 条签到记录", count)
	}

	var result status
	c.Call(t, http.MethodGet, path, access, nil, 0, &result)
	now := time.Now().In(zone)
	if !result.Today || result.JustCheckedIn || result.Month != now.Format("2006-01") || len(result.Dates) != 1 ||
		result.Dates[0] != now.Day() || result.Streak != 1 || result.Balance != 11 {
		t.Fatalf("自动签到后的状态不符: %+v", result)
	}
	key := "checkin:{" + userID + "}:" + now.Format("200601")
	if err := env.Redis.Del(t.Context(), key).Err(); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodGet, path, access, nil, 0, &result)
	bit, err := env.Redis.GetBit(t.Context(), key, int64(now.Day()-1)).Result()
	if err != nil || bit != 1 || !result.Today || result.JustCheckedIn || result.Balance != 11 {
		t.Fatalf("从 MySQL 回填位图返回 %+v，位值 %d，错误 %v", result, bit, err)
	}
	c.Call(t, http.MethodPost, path, access, nil, 0, &result)
	if !result.Today || result.JustCheckedIn || result.Balance != 11 {
		t.Fatalf("兼容签到入口返回 %+v", result)
	}
}

// refreshBody 构造刷新或注销接口所需的请求体。
func refreshBody(value string) map[string]string {
	return map[string]string{"refresh_token": value}
}
