package utils

import (
	"path/filepath"
	"strings"
)

// getFileTypeFromPath 根据文件路径判断文件类型，返回 Dify API 期望的类型字符串
// filePath: 文件的完整路径
func GetFileTypeFromPath(filePath string) string {
	ext := strings.ToLower(filepath.Ext(filePath)) // 获取文件扩展名并转换为小写，例如 ".jpg" -> "jpg"
	switch ext {
	case ".jpg", ".jpeg", ".png", ".gif", ".bmp", ".webp": // 常见图片格式
		return "image"
	case ".mp3", ".wav", ".aac", ".flac": // 常见音频格式
		return "audio"
	case ".mp4", ".avi", ".mov", ".wmv", ".flv": // 常见视频格式
		return "video"
	case ".txt", ".md", ".csv", ".json", ".xml": // 常见文本格式
		return "text"
	default:
		return "other" // 默认返回 "other" 类型，表示不识别的或通用文件类型
	}
}
