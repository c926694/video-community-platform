package user

import (
	"context"
	"errors"

	"simple_bilibili/backend/internal/pkg/media"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// verifyAvatar 校验当前用户直传的正式头像对象归属、大小与真实图片类型。
func (s *Service) verifyAvatar(ctx context.Context, userID int64, url string) error {
	err := media.VerifyOwnedImage(ctx, s.objects, "avatars", userID, url)
	if errors.Is(err, media.ErrInvalidImage) {
		return httptransport.ErrInvalidParams
	}
	return err
}

// promoteAvatar 将用户上传到临时目录的头像对象校验并转正至正式目录。
func (s *Service) promoteAvatar(ctx context.Context, userID int64, url string) (string, error) {
	promoted, err := media.PromoteOwnedImage(ctx, s.objects, "avatars", userID, url)
	if errors.Is(err, media.ErrInvalidImage) {
		return "", httptransport.ErrInvalidParams
	}
	return promoted, err
}
