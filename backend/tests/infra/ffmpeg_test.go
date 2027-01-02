package infra_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/ffmpeg"
)

// TestTranscodeQualityAndLowerQualities 验证真实 ffmpeg 探测、清晰度规划、多码率切片与封面缩略图生成。
func TestTranscodeQualityAndLowerQualities(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("本机未安装 ffmpeg")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("本机未安装 ffprobe")
	}

	dir := t.TempDir()
	sample := filepath.Join(dir, "sample.mp4")
	args := []string{
		"-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=12",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=44100",
		"-t", "2", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac", sample,
	}
	if out, err := exec.CommandContext(t.Context(), ffmpegBin, args...).CombinedOutput(); err != nil {
		t.Fatalf("生成测试视频失败: %v, %s", err, out)
	}

	client := ffmpeg.New(config.FFmpeg{Binary: ffmpegBin, ProbeBinary: ffprobeBin})
	meta, err := client.Probe(t.Context(), sample)
	if err != nil {
		t.Fatalf("探测视频失败: %v", err)
	}
	if meta.Height != 720 || meta.VideoCodec != "h264" || meta.PixFmt != "yuv420p" || !meta.HasAudio || meta.AudioCodec != "aac" {
		t.Fatalf("探测编码与分辨率不符: %+v", meta)
	}

	qualities := ffmpeg.PlannedQualities(meta)
	if len(qualities) != 3 || qualities[0].Name != "720p" || qualities[1].Name != "480p" || qualities[2].Name != "360p" {
		t.Fatalf("清晰度规划不符: %+v", qualities)
	}

	outDir := filepath.Join(dir, "hls")
	if err := client.TranscodeQuality(t.Context(), sample, outDir, meta, qualities[0], 4); err != nil {
		t.Fatalf("原画流拷贝切片失败: %v", err)
	}
	playlist, err := os.ReadFile(filepath.Join(outDir, "720p", "index.m3u8"))
	if err != nil || !strings.Contains(string(playlist), "#EXTM3U") || !strings.Contains(string(playlist), "#EXT-X-ENDLIST") {
		t.Fatalf("720p 播放列表不合法: %v", err)
	}

	if err := client.TranscodeLowerQualities(t.Context(), sample, outDir, meta, qualities[1:], 4); err != nil {
		t.Fatalf("低清晰度转码失败: %v", err)
	}
	for _, name := range []string{"480p", "360p"} {
		if _, err := os.Stat(filepath.Join(outDir, name, "index.m3u8")); err != nil {
			t.Fatalf("%s 播放列表缺失: %v", name, err)
		}
	}

	master := ffmpeg.BuildMasterPlaylist([]ffmpeg.MasterVariant{
		{Name: "720p", Width: 1280, Height: 720, Bandwidth: 1_800_000, URI: "720p/index.m3u8"},
		{Name: "360p", Width: 640, Height: 360, Bandwidth: 420_000, URI: "360p/index.m3u8"},
	})
	if !strings.Contains(master, "#EXT-X-STREAM-INF:BANDWIDTH=420000,RESOLUTION=640x360\n360p/index.m3u8") {
		t.Fatalf("主播放列表格式不符: %s", master)
	}

	coverPath := filepath.Join(dir, "cover.jpg")
	if err := client.ExtractCover(t.Context(), sample, coverPath, meta.DurationSec); err != nil {
		t.Fatalf("提取封面失败: %v", err)
	}
	thumbPath, ext, contentType, err := client.GenerateThumbnail(t.Context(), coverPath, dir)
	if err != nil {
		t.Fatalf("生成封面缩略图失败: %v", err)
	}
	info, err := os.Stat(thumbPath)
	if err != nil || info.Size() == 0 || ext == "" || contentType == "" {
		t.Fatalf("封面缩略图无效: err=%v ext=%q ct=%q", err, ext, contentType)
	}
	if ffmpeg.DefaultMaxConcurrent < 1 || ffmpeg.DefaultThreads < 2 {
		t.Fatalf("自动初始化转码资源非法: slots=%d threads=%d", ffmpeg.DefaultMaxConcurrent, ffmpeg.DefaultThreads)
	}
}
