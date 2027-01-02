package infra_test

import (
	"testing"

	"simple_bilibili/backend/internal/infra/sensitive"
)

// TestFilter 验证敏感词最长匹配检测、大小写不敏感替换及空词表安全行为。
func TestFilter(t *testing.T) {
	filter := sensitive.New([]string{" 假证 ", "假证交易", "BAD", "", " "})
	text := "介绍假证交易和 Bad"
	if word, ok := filter.FindFirst(text); !ok || word != "假证交易" {
		t.Fatalf("首个匹配为 %q，存在 %t", word, ok)
	}
	if !filter.Contains("BAD") || filter.Contains("普通内容") {
		t.Fatal("词表检测结果有误")
	}
	if got := filter.Replace(text); got != "介绍****和 ***" {
		t.Fatalf("替换结果为 %q", got)
	}
	if got := sensitive.Mask("出售假证"); got != "****" {
		t.Fatalf("内置词表的替换结果为 %q", got)
	}
	if got := sensitive.New(nil).Replace(text); got != text {
		t.Fatalf("空词表返回 %q", got)
	}
}
