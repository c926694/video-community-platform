package recommend

import "simple_bilibili/backend/internal/modules/video"

// interest 表示用户画像中的单个分区或标签兴趣权重。
type interest struct {
	ID     int64   // 分区 ID 或标签 ID
	Weight float64 // 归一化后的兴趣权重
}

// candidate 表示推荐排序阶段的单条候选视频及其综合得分。
type candidate struct {
	video.RecallMeta         // 候选视频基础元数据
	score            float64 // 候选视频综合推荐得分
}
