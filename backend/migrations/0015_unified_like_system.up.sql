CREATE TABLE `like_record` (
  `id` BIGINT NOT NULL COMMENT '点赞记录主键 ID',
  `biz_type` TINYINT NOT NULL COMMENT '业务类型（1 视频，2 评论，3 动态）',
  `target_id` BIGINT NOT NULL COMMENT '点赞目标实体 ID',
  `user_id` BIGINT NOT NULL COMMENT '点赞用户 ID',
  `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '点赞时间，精确到毫秒用于按最近点赞排序',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_like_biz_user_target` (`biz_type`, `user_id`, `target_id`),
  KEY `idx_like_user_time` (`biz_type`, `user_id`, `created_at` DESC, `target_id` DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='统一点赞关系表';

CREATE TABLE `like_stat` (
  `biz_type` TINYINT NOT NULL COMMENT '业务类型（1 视频，2 评论，3 动态）',
  `target_id` BIGINT NOT NULL COMMENT '点赞目标实体 ID',
  `like_count` BIGINT NOT NULL DEFAULT 0 COMMENT '累计有效点赞数',
  `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最近一次统计更新时间',
  PRIMARY KEY (`biz_type`, `target_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='统一点赞计数表';

CREATE TABLE `like_stat_event` (
  `id` BIGINT NOT NULL COMMENT '已处理的点赞计数聚合事件 ID',
  `biz_type` TINYINT NOT NULL COMMENT '业务类型（1 视频，2 评论，3 动态）',
  `target_id` BIGINT NOT NULL COMMENT '点赞目标实体 ID',
  `applied_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '增量写入统计的时间',
  PRIMARY KEY (`id`),
  KEY `idx_like_stat_event_target` (`biz_type`, `target_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='点赞计数聚合事件处理记录表';

INSERT IGNORE INTO `like_record` (`id`, `biz_type`, `target_id`, `user_id`, `created_at`)
SELECT `id`, 1, `video_id`, `user_id`, `updated_at`
FROM `video_interaction`
WHERE `liked` = 1;

INSERT IGNORE INTO `like_record` (`id`, `biz_type`, `target_id`, `user_id`, `created_at`)
SELECT `id`, 2, `comment_id`, `user_id`, `updated_at`
FROM `comment_reaction`
WHERE `reaction_type` = 1;

INSERT IGNORE INTO `like_stat` (`biz_type`, `target_id`, `like_count`, `updated_at`)
SELECT 1, `video_id`, `like_count`, `updated_at`
FROM `video_stat`
WHERE `like_count` > 0;

INSERT IGNORE INTO `like_stat` (`biz_type`, `target_id`, `like_count`, `updated_at`)
SELECT 2, `id`, `like_count`, `created_at`
FROM `comment`
WHERE `like_count` > 0;
