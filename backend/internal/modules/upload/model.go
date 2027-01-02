package upload

const (
	statusUploading = 0                        // 上传中
	statusCompleted = 1                        // 已完成合并或秒传
	statusCanceled  = 2                        // 已取消或已过期清理
	statusMerging   = 3                        // 合并已发起，尚未确认最终对象
	statusCanceling = 4                        // 取消中，等待分片会话结束
	chunkSize       = 8 << 20                  // 单个视频分片大小：8 MiB
	maxVideoSize    = 4 << 30                  // 单文件视频体积上限：4 GiB
	maxVideoParts   = maxVideoSize / chunkSize // 单个上传任务允许的最大分片数
)

// task 对应 MySQL upload_task 表的分片上传任务记录模型。
type task struct {
	ID          int64   `db:"id"`           // 上传任务主键 ID（Snowflake）
	UploadID    *string `db:"upload_id"`    // MinIO 分片上传会话 ID，秒传时为空
	UserID      int64   `db:"user_id"`      // 上传者用户 ID，逻辑外键关联 user 表
	FileHash    string  `db:"file_hash"`    // 小写十六进制 SHA-256 文件哈希
	FileName    string  `db:"file_name"`    // 原始文件名
	FileSize    int64   `db:"file_size"`    // 文件总字节数
	ChunkSize   int     `db:"chunk_size"`   // 单分片字节数，秒传时为 0
	TotalChunks int     `db:"total_chunks"` // 总分片数，秒传时为 0
	ObjectKey   string  `db:"object_key"`   // MinIO 目标对象键
	Status      int     `db:"status"`       // 上传状态（0 上传中，1 已完成，2 已取消/过期，3 合并待确认，4 取消待确认）
}
