package utils

const DefaultMaxLogLength = 512

func TruncateString(s string, maxLen int) string {
	if maxLen <= 0 {
		maxLen = DefaultMaxLogLength
	}
	if len(s) <= maxLen {
		return s
	}
	truncated := s[:maxLen]
	return truncated + "..."
}
