package social

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"time"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// cursorWire 定义社交模块游标编码的 JSON 载荷，携带作用域以防跨列表混用。
type cursorWire struct {
	Scope  string `json:"scope"`   // 列表查询作用域签名
	ID     int64  `json:"id"`      // 末条记录主键 ID
	TimeNS *int64 `json:"time_ns"` // 末条记录纳秒时间戳
}

// readCursor 严格解码并校验 Base64URL 游标，空字符串表示首页请求。
func readCursor(token, scope string) (*position, error) {
	if token == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		return nil, httptransport.ErrInvalidParams
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var wire cursorWire
	if err := decoder.Decode(&wire); err != nil || wire.ID <= 0 || wire.TimeNS == nil || wire.Scope != scope ||
		decoder.Decode(new(any)) != io.EOF {
		return nil, httptransport.ErrInvalidParams
	}
	return &position{ID: wire.ID, CreatedAt: time.Unix(0, *wire.TimeNS).UTC()}, nil
}

// nextCursor 将末条记录位置编码为下一页游标字符串。
func nextCursor(p cursorPage, last position, more bool) string {
	if !more {
		return ""
	}
	stamp := last.CreatedAt.UnixNano()
	raw, _ := json.Marshal(cursorWire{Scope: p.Scope, ID: last.ID, TimeNS: &stamp})
	return base64.RawURLEncoding.EncodeToString(raw)
}
