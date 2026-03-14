package fuiou

// ScanType 扫码类型枚举（字符串类型，与接口一致）
type ScanType string

// 定义所有扫码类型常量
const (
	ScanTypeMain       ScanType = "1" // 主扫
	ScanTypePassive    ScanType = "2" // 被扫
	ScanTypeDoubleFree ScanType = "3" // 双免
	ScanTypeApplePay   ScanType = "4" // applePay
	ScanTypeHuaweiPay  ScanType = "5" // 华为pay
	ScanTypeXiaomiPay  ScanType = "6" // 小米pay
)

// 中文名称映射
var scanTypeNames = map[ScanType]string{
	ScanTypeMain:       "主扫",
	ScanTypePassive:    "被扫",
	ScanTypeDoubleFree: "双免",
	ScanTypeApplePay:   "applePay",
	ScanTypeHuaweiPay:  "华为pay",
	ScanTypeXiaomiPay:  "小米pay",
}

// GetName 获取中文名称
func (st ScanType) GetName() string {
	if name, ok := scanTypeNames[st]; ok {
		return name
	}
	return "未知扫码类型"
}

// GetScanType 根据编号获取枚举
func GetScanType(code string) (ScanType, bool) {
	st := ScanType(code)
	_, exists := scanTypeNames[st]
	return st, exists
}

// IsValid 验证是否是有效扫码类型
func (st ScanType) IsValid() bool {
	_, exists := scanTypeNames[st]
	return exists
}

// AllScanTypes 返回所有扫码类型列表
func AllScanTypes() []ScanType {
	return []ScanType{
		ScanTypeMain,
		ScanTypePassive,
		ScanTypeDoubleFree,
		ScanTypeApplePay,
		ScanTypeHuaweiPay,
		ScanTypeXiaomiPay,
	}
}
