package pkg_test

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"

	"simple_bilibili/backend/internal/pkg/password"
)

// TestHashAndCompare 验证加盐密码哈希的随机性、长密码兼容性与错误口令拒绝。
func TestHashAndCompare(t *testing.T) {
	for _, value := range []string{"1", "\x00 \n", strings.Repeat("密", 1024)} {
		first, err := password.Hash(value)
		if err != nil {
			t.Fatal(err)
		}
		second, err := password.Hash(value)
		if err != nil {
			t.Fatal(err)
		}
		if first == second {
			t.Fatal("相同密码的两次哈希应使用不同的盐值")
		}
		if err := password.Compare(first, value); err != nil {
			t.Fatal(err)
		}
		if err := password.Compare(first, value+"x"); !errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
			t.Fatalf("密码不匹配时返回 %v", err)
		}
	}
}

// TestCompareLegacyBcrypt 验证兼容旧版原生 bcrypt 密码哈希校验。
func TestCompareLegacyBcrypt(t *testing.T) {
	const value = "existing-password"
	hash, err := bcrypt.GenerateFromPassword([]byte(value), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	if err := password.Compare(string(hash), value); err != nil {
		t.Fatal(err)
	}
}
