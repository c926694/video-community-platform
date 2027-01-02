package pkg_test

import (
	"errors"
	"testing"
	"time"

	gojwt "github.com/golang-jwt/jwt/v5"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/pkg/jwt"
)

// TestIssueAndParse 验证双 Token 签发、解析、类型隔离、签名/签发者与过期校验。
func TestIssueAndParse(t *testing.T) {
	cfg := config.JWT{
		Issuer:     "simple_bilibili_test",
		Secret:     "test_secret_with_more_than_thirty_two_bytes",
		AccessTTL:  15 * time.Minute,
		RefreshTTL: 7 * 24 * time.Hour,
	}
	manager := jwt.New(cfg)
	const userID int64 = 9007199254740997
	pair, err := manager.Issue(userID)
	if err != nil {
		t.Fatal(err)
	}
	if pair.Access.ExpiresIn != 900 || pair.Refresh.ExpiresIn != 604800 || pair.Access.ID == pair.Refresh.ID {
		t.Fatal("签发的凭证时效或标识不符")
	}
	claims, err := manager.Parse(pair.Access.Value, jwt.Access)
	if err != nil {
		t.Fatal(err)
	}
	if claims.UserID != userID || claims.ID != pair.Access.ID || claims.TokenType != jwt.Access {
		t.Fatalf("访问凭证声明不符: %+v", claims)
	}
	if _, err := manager.Parse(pair.Refresh.Value, jwt.Refresh); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Parse(pair.Refresh.Value, jwt.Access); !errors.Is(err, jwt.ErrInvalidClaims) {
		t.Fatalf("凭证类型不符合预期时返回 %v", err)
	}

	wrongSecret := cfg
	wrongSecret.Secret += "_different"
	if _, err := jwt.New(wrongSecret).Parse(pair.Access.Value, jwt.Access); !errors.Is(err, gojwt.ErrTokenSignatureInvalid) {
		t.Fatalf("凭证签名无效时返回 %v", err)
	}
	wrongIssuer := cfg
	wrongIssuer.Issuer = "other_issuer"
	if _, err := jwt.New(wrongIssuer).Parse(pair.Access.Value, jwt.Access); !errors.Is(err, gojwt.ErrTokenInvalidIssuer) {
		t.Fatalf("凭证签发者无效时返回 %v", err)
	}

	expiredClaims := jwt.Claims{
		UserID:    userID,
		TokenType: jwt.Access,
		RegisteredClaims: gojwt.RegisteredClaims{
			Issuer:    cfg.Issuer,
			Subject:   "9007199254740997",
			ID:        "expired-jti",
			IssuedAt:  gojwt.NewNumericDate(time.Now().Add(-2 * time.Hour)),
			ExpiresAt: gojwt.NewNumericDate(time.Now().Add(-time.Hour)),
		},
	}
	expiredToken, err := gojwt.NewWithClaims(gojwt.SigningMethodHS256, expiredClaims).SignedString([]byte(cfg.Secret))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Parse(expiredToken, jwt.Access); !errors.Is(err, gojwt.ErrTokenExpired) {
		t.Fatalf("凭证过期时返回 %v", err)
	}
}
