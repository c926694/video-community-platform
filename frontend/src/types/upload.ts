export type ImageBizType = 'avatar' | 'cover' | 'dynamic'

export interface ImagePresignRequest {
  biz_type: ImageBizType
  content_type: string
  file_size: number
}

export interface ImagePresignResponse {
  upload_url: string
  object_key: string
  public_url: string
  headers: Record<string, string>
  expires_in: number
}

export interface UploadedPartInfo {
  part_number: number
  etag: string
  size?: number
}

export interface VideoUploadInitRequest {
  file_hash: string
  file_size: number
  file_name: string
  content_type: string
}

// 0 上传中、1 已完成、2 已取消、3 合并待确认、4 取消待确认。
export type UploadStatus = 0 | 1 | 2 | 3 | 4

export interface VideoUploadInitResponse {
  status?: UploadStatus
  task_id: string
  instant: boolean
  resumed: boolean
  object_key: string
  chunk_size: number
  total_chunks: number
  uploaded_parts: UploadedPartInfo[]
}

export interface VideoPartURL {
  part_number: number
  upload_url: string
}

export interface VideoPartURLsResponse {
  urls: VideoPartURL[]
  expires_in: number
}

export interface VideoUploadCompleteResponse {
  task_id: string
  object_key: string
  status: UploadStatus
}

export interface VideoUploadTaskDetail {
  task_id: string
  file_name: string
  file_size: number
  chunk_size: number
  total_chunks: number
  object_key: string
  status: UploadStatus
  uploaded_parts: UploadedPartInfo[]
}
