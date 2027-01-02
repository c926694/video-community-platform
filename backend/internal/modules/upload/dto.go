package upload

import "simple_bilibili/backend/internal/infra/minio"

// imageInput 表示申请图片预签名直传地址的请求参数。
type imageInput struct {
	BizType     string `json:"biz_type"`     // 图片业务类型（avatar、cover、dynamic）
	ContentType string `json:"content_type"` // 图片 MIME 类型
	FileSize    int64  `json:"file_size"`    // 图片字节大小
}

// imageResponse 表示图片预签名直传响应。
type imageResponse struct {
	UploadURL string            `json:"upload_url"` // MinIO PUT 预签名直传地址
	ObjectKey string            `json:"object_key"` // 对象存储临时对象键
	PublicURL string            `json:"public_url"` // 站内可访问路径
	Headers   map[string]string `json:"headers"`    // 客户端上传时必须携带的请求头
	ExpiresIn int               `json:"expires_in"` // 预签名地址有效秒数
}

// videoInput 表示初始化或续传视频分片上传任务的请求参数。
type videoInput struct {
	FileHash    string `json:"file_hash"`    // 文件 SHA-256 哈希
	FileSize    int64  `json:"file_size"`    // 文件总字节数
	FileName    string `json:"file_name"`    // 原始文件名
	ContentType string `json:"content_type"` // 视频 MIME 类型，缺省按后缀推断
	extension   string // 入口层解析后的小写文件扩展名
}

// initResponse 表示视频上传初始化、秒传或断点续传的回执。
type initResponse struct {
	Status        int                  `json:"status"`         // 任务状态（已合并、可续传或正在核实结果）
	TaskID        int64                `json:"task_id,string"` // 上传任务主键 ID
	Instant       bool                 `json:"instant"`        // 是否命中秒传或已合并成品
	Resumed       bool                 `json:"resumed"`        // 是否复用已有分片上传会话
	ObjectKey     string               `json:"object_key"`     // MinIO 目标对象键
	ChunkSize     int                  `json:"chunk_size"`     // 单分片字节数
	TotalChunks   int                  `json:"total_chunks"`   // 分片总数
	UploadedParts []minio.UploadedPart `json:"uploaded_parts"` // MinIO 中已存在的分片清单
}

// partURLInput 表示批量签发分片直传地址的请求参数。
type partURLInput struct {
	PartNumbers []int `json:"part_numbers"` // 需要签名的分片编号列表（从 1 开始）
}

// partURL 表示单个分片的预签名上传地址。
type partURL struct {
	PartNumber int    `json:"part_number"` // 分片编号
	UploadURL  string `json:"upload_url"`  // 对应分片的预签名上传地址
}

// partURLResponse 表示批量分片预签名响应。
type partURLResponse struct {
	URLs      []partURL `json:"urls"`       // 分片预签名地址列表
	ExpiresIn int       `json:"expires_in"` // 签名有效秒数
}

// submittedPart 表示客户端提交合并时携带的单个分片校验信息。
type submittedPart struct {
	PartNumber int    `json:"part_number"` // 分片编号
	ETag       string `json:"etag"`        // 分片上传响应返回的 ETag
}

// completeInput 表示请求合并视频分片的入参。
type completeInput struct {
	Parts []submittedPart `json:"parts"` // 客户端记录的分片 ETag 列表（可选）
}

// completeResponse 表示分片合并完成或待核实状态的响应。
type completeResponse struct {
	TaskID    int64  `json:"task_id,string"` // 上传任务主键 ID
	ObjectKey string `json:"object_key"`     // 合并后的对象存储键
	Status    int    `json:"status"`         // 当前任务状态
}

// detailResponse 表示查询单个分片上传任务详情与进度的响应。
type detailResponse struct {
	TaskID        int64                `json:"task_id,string"` // 上传任务主键 ID
	FileName      string               `json:"file_name"`      // 原始文件名
	FileSize      int64                `json:"file_size"`      // 文件总字节数
	ChunkSize     int                  `json:"chunk_size"`     // 单分片字节数
	TotalChunks   int                  `json:"total_chunks"`   // 分片总数
	ObjectKey     string               `json:"object_key"`     // 目标对象键
	Status        int                  `json:"status"`         // 当前上传状态
	UploadedParts []minio.UploadedPart `json:"uploaded_parts"` // 已上传分片列表
}

// CompletedTask 对外暴露给视频投稿模块的已完成上传任务摘要。
type CompletedTask struct {
	ObjectKey string // 已完成的原始视频对象键
	FileName  string // 原始文件名
	FileSize  int64  // 文件总字节数
	FileHash  string // 文件 SHA-256 哈希
}

// toInitResponse 将上传任务模型与已传分片列表转换为初始化响应 DTO。
func toInitResponse(record task, parts []minio.UploadedPart) initResponse {
	return initResponse{
		Status:        record.Status,
		TaskID:        record.ID,
		ObjectKey:     record.ObjectKey,
		ChunkSize:     record.ChunkSize,
		TotalChunks:   record.TotalChunks,
		UploadedParts: parts,
	}
}

// toCompleteResponse 将上传任务模型转换为合并完成响应 DTO。
func toCompleteResponse(record task) completeResponse {
	return completeResponse{
		TaskID:    record.ID,
		ObjectKey: record.ObjectKey,
		Status:    record.Status,
	}
}

// toDetailResponse 将上传任务模型与分片列表转换为任务详情响应 DTO。
func toDetailResponse(record task, parts []minio.UploadedPart) detailResponse {
	return detailResponse{
		TaskID:        record.ID,
		FileName:      record.FileName,
		FileSize:      record.FileSize,
		ChunkSize:     record.ChunkSize,
		TotalChunks:   record.TotalChunks,
		ObjectKey:     record.ObjectKey,
		Status:        record.Status,
		UploadedParts: parts,
	}
}

// toCompletedTask 将上传任务模型转换为对外暴露的已完成任务摘要。
func toCompletedTask(record task) CompletedTask {
	return CompletedTask{
		ObjectKey: record.ObjectKey,
		FileName:  record.FileName,
		FileSize:  record.FileSize,
		FileHash:  record.FileHash,
	}
}
