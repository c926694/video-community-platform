package http_test

import (
	"encoding/json"
	"errors"
	nethttp "net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

func TestOK(t *testing.T) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)

	httptransport.OK(c, gin.H{"status": "ok"})

	checkResponse(t, recorder, 0, map[string]any{"status": "ok"}, "ok")
}

func TestFail(t *testing.T) {
	tests := []struct {
		code     int
		wantCode int
		msg      string
		wantMsg  string
	}{
		{code: httptransport.CodeInvalidParams, wantCode: 10001, wantMsg: "参数错误"},
		{code: httptransport.CodeUnauthorized, wantCode: 10002, wantMsg: "未登录或凭证无效"},
		{code: httptransport.CodeForbidden, wantCode: 10003, wantMsg: "无操作权限"},
		{code: httptransport.CodeNotFound, wantCode: 10004, wantMsg: "资源或接口不存在"},
		{code: httptransport.CodeTooManyReq, wantCode: 10005, wantMsg: "请求过于频繁"},
		{code: httptransport.CodeInternalError, wantCode: 10500, wantMsg: "服务内部错误"},
		{code: httptransport.CodeInvalidParams, wantCode: 10001, msg: "缺少视频 ID", wantMsg: "缺少视频 ID"},
	}
	for _, tt := range tests {
		t.Run(tt.wantMsg, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)

			httptransport.Fail(c, tt.code, tt.msg)

			checkResponse(t, recorder, tt.wantCode, nil, tt.wantMsg)
			if !c.IsAborted() {
				t.Fatal("失败响应应终止后续处理")
			}
		})
	}
}

func TestError(t *testing.T) {
	t.Run("带数据的业务错误透传", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(nethttp.MethodGet, "/", nil)

		httptransport.Error(c, httptransport.NewBizErrorWithData(httptransport.CodeVideoNotFound, "稿件不存在", map[string]any{"bv_id": "BV1"}))

		checkResponse(t, recorder, 20005, map[string]any{"bv_id": "BV1"}, "稿件不存在")
	})

	t.Run("内部错误脱敏返回10500", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(nethttp.MethodGet, "/", nil)

		httptransport.Error(c, errors.New("sql: connection refused"))

		checkResponse(t, recorder, 10500, nil, "服务内部错误")
	})
}

func checkResponse(t *testing.T, recorder *httptest.ResponseRecorder, code int, data any, msg string) {
	t.Helper()
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("HTTP 状态码为 %d，期望 %d", recorder.Code, nethttp.StatusOK)
	}

	var got map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatalf("解析响应 JSON: %v", err)
	}
	want := map[string]any{"code": float64(code), "data": data, "msg": msg}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("响应为 %v，期望 %v", got, want)
	}
}
