ALTER TABLE upload_task MODIFY COLUMN status TINYINT NOT NULL DEFAULT 0 COMMENT '上传状态（0 上传中，1 已完成，2 已取消或过期，3 合并待确认，4 取消待确认）';
