package social

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"time"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

type cursorWire struct {
	Scope  string `json:"scope"`
	ID     int64  `json:"id"`
	TimeNS *int64 `json:"time_ns"`
}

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
	return &position{wire.ID, time.Unix(0, *wire.TimeNS).UTC()}, nil
}

func nextCursor(p cursorPage, last position, more bool) string {
	if !more {
		return ""
	}
	stamp := last.CreatedAt.UnixNano()
	raw, _ := json.Marshal(cursorWire{p.Scope, last.ID, &stamp})
	return base64.RawURLEncoding.EncodeToString(raw)
}
