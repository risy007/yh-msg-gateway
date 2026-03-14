package fuiou

import "fmt"

// PayType 支付类型枚举（字符串类型，与接口格式一致）
type PayType string

// 定义所有支付类型常量
const (
	PayTypeWechat      PayType = "1"  // 微信
	PayTypeAlipay      PayType = "2"  // 支付宝
	PayTypeBankCard    PayType = "3"  // 银行卡
	PayTypeCash        PayType = "4"  // 现金
	PayTypeNoCard      PayType = "5"  // 无卡支付
	PayTypeQQWallet    PayType = "6"  // QQ钱包
	PayTypeBaiduWallet PayType = "7"  // 百度钱包
	PayTypeJDWallet    PayType = "8"  // 京东钱包
	PayTypeUnionpayQR  PayType = "9"  // 银联二维码
	PayTypeYizhifu     PayType = "10" // 翼支付
	// PayTypeBankCardPreAuth             PayType = "10" // 银行卡预授权（与翼支付同编码，需业务区分）
	// PayTypeBankCardInstallment         PayType = "11" // 银行卡分期
	PayTypeCashPositive                PayType = "11" // 现金交易正（与银行卡分期同编码）
	PayTypeCashRefundNegative          PayType = "12" // 现金交易退款反
	PayTypeWechatPreAuth               PayType = "13" // 微信预授权
	PayTypeWechatPreAuthCancel         PayType = "14" // 微信预授权撤销
	PayTypeWechatPreAuthFinish         PayType = "15" // 微信预授权完成
	PayTypeWechatPreAuthFinishCancel   PayType = "16" // 微信预授权完成撤销
	PayTypeAlipayPreAuth               PayType = "17" // 支付宝预授权
	PayTypeAlipayPreAuthCancel         PayType = "18" // 支付宝预授权撤销
	PayTypeAlipayPreAuthFinish         PayType = "19" // 支付宝预授权完成
	PayTypeAlipayPreAuthFinishCancel   PayType = "20" // 支付宝预授权完成撤销
	PayTypeAlipayHuabeiInstallment     PayType = "21" // 支付宝花呗分期
	PayTypeAlipayKoubeiInstallment     PayType = "22" // 口碑花呗分期
	PayTypeDigitalCurrency             PayType = "30" // 数字货币
	PayTypeAlipayCreditCardInstallment PayType = "31" // 主扫支付宝信用卡分期
	PayTypeUnionpayNoCardInstallment   PayType = "32" // 主扫银联无卡分期
	PayTypeJDBaitiaoInstallment        PayType = "33" // 京东白条分期
)

// 中文名称映射
var payTypeNames = map[PayType]string{
	PayTypeWechat:      "微信",
	PayTypeAlipay:      "支付宝",
	PayTypeBankCard:    "银行卡",
	PayTypeCash:        "现金",
	PayTypeNoCard:      "无卡支付",
	PayTypeQQWallet:    "QQ钱包",
	PayTypeBaiduWallet: "百度钱包",
	PayTypeJDWallet:    "京东钱包",
	PayTypeUnionpayQR:  "银联二维码",
	PayTypeYizhifu:     "翼支付",
	// PayTypeBankCardPreAuth:             "银行卡预授权",
	// PayTypeBankCardInstallment:         "银行卡分期",
	PayTypeCashPositive:                "现金交易正",
	PayTypeCashRefundNegative:          "现金交易退款反",
	PayTypeWechatPreAuth:               "微信预授权",
	PayTypeWechatPreAuthCancel:         "微信预授权撤销",
	PayTypeWechatPreAuthFinish:         "微信预授权完成",
	PayTypeWechatPreAuthFinishCancel:   "微信预授权完成撤销",
	PayTypeAlipayPreAuth:               "支付宝预授权",
	PayTypeAlipayPreAuthCancel:         "支付宝预授权撤销",
	PayTypeAlipayPreAuthFinish:         "支付宝预授权完成",
	PayTypeAlipayPreAuthFinishCancel:   "支付宝预授权完成撤销",
	PayTypeAlipayHuabeiInstallment:     "支付宝花呗分期",
	PayTypeAlipayKoubeiInstallment:     "口碑花呗分期",
	PayTypeDigitalCurrency:             "数字货币",
	PayTypeAlipayCreditCardInstallment: "主扫支付宝信用卡分期",
	PayTypeUnionpayNoCardInstallment:   "主扫银联无卡分期",
	PayTypeJDBaitiaoInstallment:        "京东白条分期",
}

// GetName 获取中文名称
func (pt PayType) GetName() string {
	if name, ok := payTypeNames[pt]; ok {
		return name
	}
	return fmt.Sprintf("未知类型(%s)", pt)
}

// GetPayType 根据编号获取枚举
func GetPayType(code string) (PayType, bool) {
	pt := PayType(code)
	_, exists := payTypeNames[pt]
	return pt, exists
}

// IsValid 验证是否是有效支付类型
func (pt PayType) IsValid() bool {
	_, exists := payTypeNames[pt]
	return exists
}

// AllPayTypes 返回所有支付类型列表
func AllPayTypes() []PayType {
	types := make([]PayType, 0, len(payTypeNames))
	for pt := range payTypeNames {
		types = append(types, pt)
	}
	return types
}
