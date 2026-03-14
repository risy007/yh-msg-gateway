package fuiou

import "fmt"

// CardAttribute 卡属性枚举（字符串类型，保留前导零）
type CardType string

// 定义所有卡属性常量
const (
	CardTypeDebit       CardType = "01" // 借记卡
	CardTypeCredit      CardType = "02" // 信用卡
	CardTypeQuasiCredit CardType = "03" // 准贷记卡
	CardTypePrepaid     CardType = "04" // 预付卡
)

// 中文名称映射
var cardAttrNames = map[CardType]string{
	CardTypeDebit:       "借记卡",
	CardTypeCredit:      "信用卡",
	CardTypeQuasiCredit: "准贷记卡",
	CardTypePrepaid:     "预付卡",
}

// GetName 获取中文名称
func (ca CardType) GetName() string {
	if name, ok := cardAttrNames[ca]; ok {
		return name
	}
	return fmt.Sprintf("未知卡属性(%s)", ca)
}

// GetCardAttribute 根据编号获取枚举
func GetCardAttribute(code string) (CardType, bool) {
	ca := CardType(code)
	_, exists := cardAttrNames[ca]
	return ca, exists
}

// IsValid 验证是否是有效卡属性
func (ca CardType) IsValid() bool {
	_, exists := cardAttrNames[ca]
	return exists
}

// AllCardAttributes 返回所有卡属性列表
func AllCardAttributes() []CardType {
	return []CardType{
		CardTypeDebit,
		CardTypeCredit,
		CardTypeQuasiCredit,
		CardTypePrepaid,
	}
}
