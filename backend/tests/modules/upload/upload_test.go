package upload_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"image"
	"image/png"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"

	"simple_bilibili/backend/tests/testutil"
)

// signedImage 映射图片预签名接口返回的对象上传凭据。
type signedImage struct {
	UploadURL string            `json:"upload_url"` // MinIO 直传预签名地址
	ObjectKey string            `json:"object_key"` // MinIO 临时对象键
	PublicURL string            `json:"public_url"` // 对外相对访问路径
	Headers   map[string]string `json:"headers"`    // 直传必填请求头
	ExpiresIn int               `json:"expires_in"` // 预签名有效秒数
}

// TestUploadIntegration 端到端验证图片预签名转正、伪造内容核验拒绝以及视频分片上传/续传/秒传/取消流程。
func TestUploadIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_UPLOAD_INTEGRATION") != "1" && os.Getenv("BILIBILI_USER_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_UPLOAD_INTEGRATION=1 或 BILIBILI_USER_INTEGRATION=1 以运行上传模块集成测试")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-upload-test", true)
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err != nil {
		t.Fatal(err)
	}
	ip := "2001:db8:up::" + hex.EncodeToString(seed[:2])
	env := testutil.StartHTTPApp(t, cfg, ip)
	c := env.Client

	nonce := hex.EncodeToString(seed[:])
	firstTokens, firstUser := c.Register(t, "up1_"+nonce, "1", "")
	secondTokens, secondUser := c.Register(t, "up2_"+nonce, "1", "")
	userIDs := []string{firstUser.ID, secondUser.ID}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		keys := []string{"rate:auth:register:" + ip}
		for _, id := range userIDs {
			env.CleanCheckin(t, ctx, id)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM upload_task WHERE user_id = ?", id); err != nil {
				t.Error(err)
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id); err != nil {
				t.Error(err)
			}
			keys = append(keys, "user:refresh:"+id)
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	t.Run("图片预签名与头像转正清理", func(t *testing.T) {
		verifyImagePresignAndPromotion(t, env, firstTokens.Access, secondTokens.Access, firstUser.ID)
	})
	t.Run("视频分片上传续传秒传与取消", func(t *testing.T) {
		verifyVideoMultipartUpload(t, env, firstTokens.Access, secondTokens.Access, firstUser.ID)
	})
}

// verifyImagePresignAndPromotion 验证头像/封面/动态图片预签名、tmp 匿名禁止、转正替换旧图以及伪造内容拦截。
func verifyImagePresignAndPromotion(t *testing.T, env *testutil.Env, access, otherAccess, userID string) {
	t.Helper()
	c := env.Client
	cfg := env.Config.MinIO
	var pngFile bytes.Buffer
	if err := png.Encode(&pngFile, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	path := testutil.UploadsURL + "/image-presign"
	input := map[string]any{"biz_type": "avatar", "content_type": "image/png", "file_size": pngFile.Len()}
	c.Call(t, http.MethodPost, path, "", input, 10002, nil)
	c.Call(t, http.MethodPost, path, access, map[string]any{
		"biz_type": "avatar", "content_type": "image/png", "file_size": (5 << 20) + 1,
	}, 10001, nil)

	var signed signedImage
	c.Call(t, http.MethodPost, path, access, input, 0, &signed)
	if signed.ExpiresIn != 300 || signed.Headers["Content-Type"] != "image/png" ||
		!strings.HasPrefix(signed.UploadURL, "http://"+cfg.PublicEndpoint+"/"+cfg.Bucket+"/") ||
		!strings.HasPrefix(signed.ObjectKey, "tmp/avatars/"+userID+"/") || signed.PublicURL != "/storage/"+signed.ObjectKey {
		t.Fatalf("头像预签名响应不符: %+v", signed)
	}
	update := map[string]string{"nickname": "新昵称", "avatar_url": signed.PublicURL}
	c.Call(t, http.MethodPut, testutil.UsersURL+"/me", access, update, 10001, nil)
	c.PutPresigned(t, signed.UploadURL, signed.Headers, pngFile.Bytes())

	privRes, err := c.HTTP.Get("http://" + cfg.PublicEndpoint + "/" + cfg.Bucket + "/" + signed.ObjectKey)
	if err != nil {
		t.Fatal(err)
	}
	privRes.Body.Close()
	if privRes.StatusCode != http.StatusForbidden {
		t.Fatalf("临时目录应拒绝匿名读取，返回 HTTP %d", privRes.StatusCode)
	}
	c.Call(t, http.MethodPut, testutil.UsersURL+"/me", otherAccess, update, 10001, nil)

	var saved testutil.Profile
	c.Call(t, http.MethodPut, testutil.UsersURL+"/me", access, update, 0, &saved)
	wantAvatarURL := strings.Replace(signed.PublicURL, "/storage/tmp/", "/storage/", 1)
	if saved.AvatarURL != wantAvatarURL || saved.ID != userID {
		t.Fatalf("保存头像后的用户资料不符: %+v，期望 %q", saved, wantAvatarURL)
	}
	if _, err := env.Objects.StatObject(t.Context(), cfg.Bucket, signed.ObjectKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("转正后临时头像对象应已删除，查询返回 %v", err)
	}

	var secondSigned signedImage
	c.Call(t, http.MethodPost, path, access, input, 0, &secondSigned)
	c.PutPresigned(t, secondSigned.UploadURL, secondSigned.Headers, pngFile.Bytes())
	var secondSaved testutil.Profile
	c.Call(t, http.MethodPut, testutil.UsersURL+"/me", access, map[string]string{"nickname": "新昵称", "avatar_url": secondSigned.PublicURL}, 0, &secondSaved)
	oldAvatarKey := strings.TrimPrefix(saved.AvatarURL, "/storage/")
	if _, err := env.Objects.StatObject(t.Context(), cfg.Bucket, oldAvatarKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("更换新头像后旧头像应已删除，查询返回 %v", err)
	}

	for biz, prefix := range map[string]string{"cover": "covers", "dynamic": "dynamics"} {
		var extra signedImage
		c.Call(t, http.MethodPost, path, access, map[string]any{
			"biz_type": biz, "content_type": "image/png", "file_size": pngFile.Len(),
		}, 0, &extra)
		if !strings.HasPrefix(extra.ObjectKey, "tmp/"+prefix+"/"+userID+"/") {
			t.Fatalf("图片目标目录不符: %s", extra.ObjectKey)
		}
		c.PutPresigned(t, extra.UploadURL, extra.Headers, pngFile.Bytes())
	}

	text := []byte("文件内容为文本")
	var forged signedImage
	c.Call(t, http.MethodPost, path, access, map[string]any{
		"biz_type": "avatar", "content_type": "image/png", "file_size": len(text),
	}, 0, &forged)
	c.PutPresigned(t, forged.UploadURL, forged.Headers, text)
	update["avatar_url"] = forged.PublicURL
	c.Call(t, http.MethodPut, testutil.UsersURL+"/me", access, update, 10001, nil)
	if _, err := env.Objects.StatObject(t.Context(), cfg.Bucket, forged.ObjectKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("核验失败的对象应已删除，查询返回 %v", err)
	}
	c.Call(t, http.MethodGet, testutil.UsersURL+"/me", access, nil, 0, &saved)
	if saved.AvatarURL != secondSaved.AvatarURL {
		t.Fatalf("数据库头像地址为 %q，期望 %q", saved.AvatarURL, secondSaved.AvatarURL)
	}
}

// verifyVideoMultipartUpload 验证大文件分片初始化、断点续传、合片重试幂等、跨用户秒传与任务取消。
func verifyVideoMultipartUpload(t *testing.T, env *testutil.Env, access, otherAccess, userID string) {
	t.Helper()
	c := env.Client
	const chunkSize = 8 << 20
	payload := append(bytes.Repeat([]byte{0x61}, chunkSize), bytes.Repeat([]byte{0x62}, 1<<20)...)
	initPath := testutil.UploadsURL + "/video/init"
	input := map[string]any{
		"file_name": "direct.mp4", "content_type": "video/mp4",
		"file_hash": fmt.Sprintf("%x", sha256.Sum256(payload)), "file_size": len(payload),
	}
	var initialized testutil.VideoTask
	c.Call(t, http.MethodPost, initPath, access, input, 0, &initialized)
	id, err := strconv.ParseInt(initialized.ID, 10, 64)
	if err != nil || id <= 0 || initialized.Instant || initialized.Resumed || initialized.TotalChunks != 2 ||
		initialized.ChunkSize != chunkSize || initialized.UploadedParts == nil || len(initialized.UploadedParts) != 0 ||
		initialized.ObjectKey != "raw/"+userID+"/"+initialized.ID+".mp4" {
		t.Fatalf("视频初始化响应不符: %+v", initialized)
	}

	taskPath := testutil.UploadsURL + "/video/" + initialized.ID
	c.Call(t, http.MethodGet, taskPath, otherAccess, nil, 10003, nil)
	c.Call(t, http.MethodGet, testutil.UploadsURL+"/video/1", access, nil, 20001, nil)
	c.Call(t, http.MethodPost, taskPath+"/part-urls", access, map[string]any{"part_numbers": []int{3}}, 10001, nil)
	c.Call(t, http.MethodPost, taskPath+"/complete", access, nil, 20003, nil)

	var signed testutil.SignedParts
	c.Call(t, http.MethodPost, taskPath+"/part-urls", access, map[string]any{"part_numbers": []int{1, 2}}, 0, &signed)
	if signed.ExpiresIn != 900 || len(signed.URLs) != 2 || signed.URLs[0].Number != 1 || signed.URLs[1].Number != 2 {
		t.Fatalf("分片预签名响应不符: %+v", signed)
	}
	firstETag := c.PutPresigned(t, signed.URLs[0].URL, nil, payload[:chunkSize])

	var resumed testutil.VideoTask
	c.Call(t, http.MethodPost, initPath, access, input, 0, &resumed)
	if !resumed.Resumed || resumed.Instant || resumed.ID != initialized.ID || len(resumed.UploadedParts) != 1 ||
		resumed.UploadedParts[0].PartNumber != 1 || resumed.UploadedParts[0].Size != chunkSize ||
		strings.Trim(resumed.UploadedParts[0].ETag, "\"") != strings.Trim(firstETag, "\"") {
		t.Fatalf("断点续传返回分片不符: %+v", resumed)
	}
	var detail testutil.VideoTask
	c.Call(t, http.MethodGet, taskPath, access, nil, 0, &detail)
	if detail.Status != 0 || len(detail.UploadedParts) != 1 {
		t.Fatalf("上传中任务详情不符: %+v", detail)
	}
	secondETag := c.PutPresigned(t, signed.URLs[1].URL, nil, payload[chunkSize:])
	parts := []map[string]any{{"part_number": 2, "etag": secondETag}, {"part_number": 1, "etag": firstETag}}
	var complete testutil.VideoTask
	c.Call(t, http.MethodPost, taskPath+"/complete", access, map[string]any{"parts": parts}, 0, &complete)
	if complete.Status != 1 || complete.ObjectKey != initialized.ObjectKey || complete.ID != initialized.ID {
		t.Fatalf("视频合片响应不符: %+v", complete)
	}

	var retry testutil.VideoTask
	c.Call(t, http.MethodPost, taskPath+"/complete", access, nil, 0, &retry)
	if retry.ID != complete.ID || retry.Status != 1 || retry.ObjectKey != complete.ObjectKey {
		t.Fatalf("重试回执不符: %+v", retry)
	}
	c.Call(t, http.MethodPost, taskPath+"/abort", access, nil, 20002, nil)

	merged, err := env.Objects.GetObject(t.Context(), env.Config.MinIO.Bucket, initialized.ObjectKey, miniogo.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer merged.Close()
	got, err := io.ReadAll(merged)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("合并后的对象内容不符，大小 %d", len(got))
	}

	var instant testutil.VideoTask
	c.Call(t, http.MethodPost, initPath, otherAccess, input, 0, &instant)
	if !instant.Instant || instant.Resumed || instant.ID == initialized.ID || instant.ObjectKey != initialized.ObjectKey ||
		instant.TotalChunks != 0 || instant.ChunkSize != 0 || instant.UploadedParts == nil || len(instant.UploadedParts) != 0 {
		t.Fatalf("跨用户秒传响应不符: %+v", instant)
	}

	input["file_hash"] = fmt.Sprintf("%x", sha256.Sum256([]byte("abort-video")))
	var aborted testutil.VideoTask
	c.Call(t, http.MethodPost, initPath, access, input, 0, &aborted)
	abortPath := testutil.UploadsURL + "/video/" + aborted.ID
	c.Call(t, http.MethodPost, abortPath+"/abort", access, nil, 0, nil)
	c.Call(t, http.MethodGet, abortPath, access, nil, 0, &aborted)
	if aborted.Status != 2 {
		t.Fatalf("取消后的任务状态为 %d", aborted.Status)
	}
	c.Call(t, http.MethodPost, abortPath+"/abort", access, nil, 20002, nil)
	input["file_name"] = "unsupported.bin"
	c.Call(t, http.MethodPost, initPath, access, input, 20004, nil)
}
