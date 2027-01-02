package pkg_test

import (
	"encoding/base64"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"simple_bilibili/backend/internal/pkg/pagination"
)

// TestVideoCursorRoundTrip 验证各排序维度与作用域的视频游标编码与解码往返一致。
func TestVideoCursorRoundTrip(t *testing.T) {
	stamp := time.Unix(1_800_000_000, 123).UnixNano()
	count := int64(9007199254740999)
	zero := int64(0)
	score := 19.125
	const id int64 = 9007199254740993
	for _, want := range []pagination.VideoCursor{
		{Sort: pagination.Latest, Scope: pagination.Public, ID: id, TimeNS: &stamp},
		{Sort: pagination.Latest, Scope: pagination.Mine, ID: id, TimeNS: &stamp},
		{Sort: pagination.Play, Scope: pagination.Public, ID: id, Count: &count},
		{Sort: pagination.Danmaku, Scope: pagination.Mine, ID: id, Count: &zero},
		{Sort: pagination.Hot, Scope: pagination.Public, ID: id, Score: &score},
	} {
		token, err := pagination.EncodeVideoCursor(want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pagination.DecodeVideoCursor(token, want.Sort, want.Scope)
		if err != nil || !reflect.DeepEqual(got, &want) {
			t.Fatalf("游标往返校验失败，得到 %+v，错误 %v", got, err)
		}
	}
	if cursor, err := pagination.DecodeVideoCursor("", pagination.Latest, pagination.Public); err != nil || cursor != nil {
		t.Fatalf("空游标应表示首页，得到 %+v，错误 %v", cursor, err)
	}
}

// TestDecodeInvalidVideoCursor 验证严格拒绝格式篡改、溢出、字段缺失与跨作用域的非法游标。
func TestDecodeInvalidVideoCursor(t *testing.T) {
	for _, tc := range []struct{ name, payload, sort, scope string }{
		{"非法 JSON", `{`, pagination.Latest, pagination.Public},
		{"缺少 ID", `{"sort":"latest","scope":"public","time_ns":1}`, pagination.Latest, pagination.Public},
		{"ID 非正数", `{"sort":"latest","scope":"public","id":0,"time_ns":1}`, pagination.Latest, pagination.Public},
		{"ID 类型错误", `{"sort":"latest","scope":"public","id":"1","time_ns":1}`, pagination.Latest, pagination.Public},
		{"缺少时间", `{"sort":"latest","scope":"public","id":1}`, pagination.Latest, pagination.Public},
		{"缺少弹幕数", `{"sort":"danmaku","scope":"public","id":1}`, pagination.Danmaku, pagination.Public},
		{"缺少分数", `{"sort":"hot","scope":"public","id":1,"rank_score":null}`, pagination.Hot, pagination.Public},
		{"切换前的热门游标", `{"sort":"hot","scope":"public","id":1,"score":8.5}`, pagination.Hot, pagination.Public},
		{"多余排序值", `{"sort":"play","scope":"public","id":1,"count":3,"score":2}`, pagination.Play, pagination.Public},
		{"非有限分数", `{"sort":"hot","scope":"public","id":1,"rank_score":1e999}`, pagination.Hot, pagination.Public},
		{"非数值分数", `{"sort":"hot","scope":"public","id":1,"rank_score":"NaN"}`, pagination.Hot, pagination.Public},
		{"整数溢出", `{"sort":"play","scope":"public","id":1,"count":9223372036854775808}`, pagination.Play, pagination.Public},
		{"未知字段", `{"sort":"play","scope":"public","id":1,"count":3,"other":true}`, pagination.Play, pagination.Public},
		{"尾随数据", `{"sort":"play","scope":"public","id":1,"count":3}{}`, pagination.Play, pagination.Public},
		{"排序不符", `{"sort":"play","scope":"public","id":1,"count":3}`, pagination.Danmaku, pagination.Public},
		{"范围不符", `{"sort":"play","scope":"mine","id":1,"count":3}`, pagination.Play, pagination.Public},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := base64.RawURLEncoding.EncodeToString([]byte(tc.payload))
			if _, err := pagination.DecodeVideoCursor(token, tc.sort, tc.scope); !errors.Is(err, pagination.ErrInvalidVideoCursor) {
				t.Fatalf("非法游标返回 %v", err)
			}
		})
	}
	if _, err := pagination.DecodeVideoCursor("%%%illegal", pagination.Latest, pagination.Public); !errors.Is(err, pagination.ErrInvalidVideoCursor) {
		t.Fatalf("非法 Base64 返回 %v", err)
	}
	valid := base64.RawURLEncoding.EncodeToString([]byte(`{"sort":"latest","scope":"public","id":1,"time_ns":1}`))
	if _, err := pagination.DecodeVideoCursor(valid+"\n", pagination.Latest, pagination.Public); !errors.Is(err, pagination.ErrInvalidVideoCursor) {
		t.Fatalf("含换行符的游标返回 %v", err)
	}
}

// TestEncodeInvalidVideoCursor 验证拒绝编码 NaN 与无穷大热度分游标。
func TestEncodeInvalidVideoCursor(t *testing.T) {
	for _, score := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := pagination.EncodeVideoCursor(pagination.VideoCursor{Sort: pagination.Hot, Scope: pagination.Public, ID: 1, Score: &score}); !errors.Is(err, pagination.ErrInvalidVideoCursor) {
			t.Fatalf("非法分数返回 %v", err)
		}
	}
}
