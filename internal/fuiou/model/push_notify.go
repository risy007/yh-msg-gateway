package fuiou

import (
	"encoding/json"
	"fmt"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// PushData 富友推送数据结构，用于接收码牌收款通知

type PushNotify struct {
	Version         string   `json:"version"`
	InsCd           string   `json:"ins_cd" desc:"机构号"`
	MerchantNoFuiou string   `json:"merchantno_fuiou" desc:"富友商户号"`
	CardType        CardType `json:"card_type" desc:"卡属性"`  // 01借记卡,02信用卡,03准贷记卡,04预付卡
	PayType         PayType  `json:"pay_type" desc:"交易类型"`  // 1微信 2支付宝 3银行卡 4现金...
	ScanType        ScanType `json:"scan_type" desc:"扫码类型"` // 1主扫 2被扫 3双免 4applePay...
	TerminalId      string   `json:"terminal_id" desc:"富友终端号"`
	OutTradeNo      string   `json:"out_trade_no" desc:"富友支付订单号"`   // 富友支付订单号
	RetriRefNo      string   `json:"retri_ref_no" desc:"扫码支付参考号"`   // 扫码支付参考号
	OutRefundNo     string   `json:"out_refund_no" desc:"富友退款订单号"`  // 退款/撤销原交易号
	PayStatus       string   `json:"pay_status" desc:"交易状态"`        // 交易状态
	PayMsg          string   `json:"pay_msg" desc:"状态描述"`           // 状态描述
	TotalFee        string   `json:"total_fee" desc:"交易金额"`         // 总交易金额（分）
	RefundFee       string   `json:"refund_fee" desc:"退款金额"`        // 退款金额（分）
	CreateTime      string   `json:"createtime" desc:"交易时间"`        // yyyyMMddHHmmss
	SettleDate      string   `json:"settle_date" desc:"富友清算日期"`     // yyyyMMdd
	CardnoEncrypt   string   `json:"cardno_encrypt" desc:"加密卡号"`    // MD5+salt加密
	Cardno          string   `json:"cardno" desc:"卡号（前6后4）"`        // 前6后4
	Issuer          string   `json:"issuer" desc:"发卡行代码"`           // 发卡行代码
	TerminalTrace   string   `json:"terminal_trace" desc:"凭证号"`     // 凭证号
	Reference       string   `json:"reference" desc:"备注"`           // 备注
	BuyerId         string   `json:"buyer_id" desc:"买家在渠道的账号"`      // openid
	InOrderNo       string   `json:"in_order_no" desc:"商户订单号"`      // 商户订单号
	ChannelTradeNo  string   `json:"channel_trade_no" desc:"通道订单号"` // 通道订单号
	KeySign         string   `json:"key_sign"`                      // 签名
	ReservedDsTp    string   `json:"reserved_ds_tp"`                // 新蓝海标识
	ShopCd          string   `json:"shop_cd" desc:"门店编号"`           // 门店编号
	ShopName        string   `json:"shop_name" desc:"门店名称"`         // 门店名称
}

// UnmarshalJSON 自定义反序列化
func (pn *PushNotify) UnmarshalJSON(data []byte) error {
	// 临时结构体用于接收原始数据
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("PushNotify 反序列化失败: %w", err)
	}

	// 字符串字段直接赋值
	if v, ok := raw["version"].(string); ok {
		pn.Version = v
	}
	if v, ok := raw["ins_cd"].(string); ok {
		pn.InsCd = v
	}
	if v, ok := raw["merchantno_fuiou"].(string); ok {
		pn.MerchantNoFuiou = v
	}
	if v, ok := raw["terminal_id"].(string); ok {
		pn.TerminalId = v
	}
	if v, ok := raw["out_trade_no"].(string); ok {
		pn.OutTradeNo = v
	}
	if v, ok := raw["retri_ref_no"].(string); ok {
		pn.RetriRefNo = v
	}
	if v, ok := raw["out_refund_no"].(string); ok {
		pn.OutRefundNo = v
	}
	if v, ok := raw["pay_status"].(string); ok {
		pn.PayStatus = v
	}
	if v, ok := raw["pay_msg"].(string); ok {
		pn.PayMsg = v
	}
	if v, ok := raw["total_fee"].(string); ok {
		pn.TotalFee = v
	}
	if v, ok := raw["refund_fee"].(string); ok {
		pn.RefundFee = v
	}
	if v, ok := raw["createtime"].(string); ok {
		pn.CreateTime = v
	}
	if v, ok := raw["settle_date"].(string); ok {
		pn.SettleDate = v
	}
	if v, ok := raw["cardno_encrypt"].(string); ok {
		pn.CardnoEncrypt = v
	}
	if v, ok := raw["cardno"].(string); ok {
		pn.Cardno = v
	}
	if v, ok := raw["issuer"].(string); ok {
		pn.Issuer = v
	}
	if v, ok := raw["terminal_trace"].(string); ok {
		pn.TerminalTrace = v
	}
	if v, ok := raw["reference"].(string); ok {
		pn.Reference = v
	}
	if v, ok := raw["buyer_id"].(string); ok {
		pn.BuyerId = v
	}
	if v, ok := raw["in_order_no"].(string); ok {
		pn.InOrderNo = v
	}
	if v, ok := raw["channel_trade_no"].(string); ok {
		pn.ChannelTradeNo = v
	}
	if v, ok := raw["reserved_ds_tp"].(string); ok {
		pn.ReservedDsTp = v
	}
	if v, ok := raw["shop_cd"].(string); ok {
		pn.ShopCd = v
	}
	if v, ok := raw["shop_name"].(string); ok {
		pn.ShopName = v
	}

	// 枚举类型字段（带验证）
	if v, ok := raw["card_type"].(string); ok {
		if ct, ok := GetCardAttribute(v); ok {
			pn.CardType = ct
		} else {
			return fmt.Errorf("无效的卡类型: %s", v)
		}
	}
	if v, ok := raw["pay_type"].(string); ok {
		if pt, ok := GetPayType(v); ok {
			pn.PayType = pt
		} else {
			return fmt.Errorf("无效的支付类型: %v", v)
		}
	}
	if v, ok := raw["scan_type"].(string); ok {
		if st, ok := GetScanType(v); ok {
			pn.ScanType = st
		} else {
			return fmt.Errorf("无效的扫码类型: %s", v)
		}
	}

	// 处理 key_sign（不序列化，但需要从原始数据读取）
	if v, ok := raw["key_sign"].(string); ok {
		pn.KeySign = v
	}

	return nil
}

// MarshalJSON 自定义序列化（KeySign 不会被序列化）
func (pn PushNotify) MarshalJSON() ([]byte, error) {
	// 创建临时 map 用于序列化
	raw := map[string]interface{}{
		"version":          pn.Version,
		"ins_cd":           pn.InsCd,
		"merchantno_fuiou": pn.MerchantNoFuiou,
		"card_type":        pn.CardType,
		"pay_type":         pn.PayType,
		"scan_type":        pn.ScanType,
		"terminal_id":      pn.TerminalId,
		"out_trade_no":     pn.OutTradeNo,
		"retri_ref_no":     pn.RetriRefNo,
		"out_refund_no":    pn.OutRefundNo,
		"pay_status":       pn.PayStatus,
		"pay_msg":          pn.PayMsg,
		"total_fee":        pn.TotalFee,
		"refund_fee":       pn.RefundFee,
		"createtime":       pn.CreateTime,
		"settle_date":      pn.SettleDate,
		"cardno_encrypt":   pn.CardnoEncrypt,
		"cardno":           pn.Cardno,
		"issuer":           pn.Issuer,
		"terminal_trace":   pn.TerminalTrace,
		"reference":        pn.Reference,
		"buyer_id":         pn.BuyerId,
		"in_order_no":      pn.InOrderNo,
		"channel_trade_no": pn.ChannelTradeNo,
		"reserved_ds_tp":   pn.ReservedDsTp,
		"shop_cd":          pn.ShopCd,
		"shop_name":        pn.ShopName,
	}

	return json.Marshal(raw)
}

// String 辅助方法：返回格式化字符串
func (pn PushNotify) String() string {
	raw := map[string]interface{}{
		"version":          pn.Version,
		"ins_cd":           pn.InsCd,
		"merchantno_fuiou": pn.MerchantNoFuiou,
		"card_type":        pn.CardType.GetName(),
		"pay_type":         pn.PayType.GetName(),
		"scan_type":        pn.ScanType.GetName(),
		"terminal_id":      pn.TerminalId,
		"out_trade_no":     pn.OutTradeNo,
		"retri_ref_no":     pn.RetriRefNo,
		"out_refund_no":    pn.OutRefundNo,
		"pay_status":       pn.PayStatus,
		"pay_msg":          pn.PayMsg,
		"total_fee":        pn.TotalFee,
		"refund_fee":       pn.RefundFee,
		"createtime":       pn.CreateTime,
		"settle_date":      pn.SettleDate,
		"cardno_encrypt":   pn.CardnoEncrypt,
		"cardno":           pn.Cardno,
		"issuer":           pn.Issuer,
		"terminal_trace":   pn.TerminalTrace,
		"reference":        pn.Reference,
		"buyer_id":         pn.BuyerId,
		"in_order_no":      pn.InOrderNo,
		"channel_trade_no": pn.ChannelTradeNo,
		"reserved_ds_tp":   pn.ReservedDsTp,
		"shop_cd":          pn.ShopCd,
		"shop_name":        pn.ShopName,
	}

	data, _ := json.Marshal(raw)
	return string(data)
}

/*
<div align="center">

### 【收款通知】

| | | |
|---|---|---|
| **卡属性** | **：** | 未知卡属性() |
| **交易类型** | **：** | 支付宝 |
| **扫码类型** | **：** | 主扫 |
| **富友支付订单号** | **：** | `T4114153948251231211801636001` |
| **扫码支付参考号** | **：** | `242001862211` |
| **状态描述** | **：** | ✅ pay success |
| **交易金额** | **：** | <font color="#27AE60"> **¥0.01** </font> |
| **交易时间** | **：** | `2025-12-31 21:18:07` |
| **凭证号** | **：** | `242001862211` |
| **通道订单号** | **：** | `2025123122001490401429729458` |

</div>
*/

func (pn PushNotify) WxWHMsg() (weixin.WHTxMessage, error) {
	var sb strings.Builder
	sb.WriteString(" ##【收款通知】\n")

	val := reflect.ValueOf(&pn).Elem()
	typ := val.Type()

	// 遍历结构体字段
	for i := 0; i < val.NumField(); i++ {
		field := val.Field(i)
		fieldTyp := typ.Field(i)
		descTag := fieldTyp.Tag.Get("desc")

		if descTag == "" {
			continue // 跳过没有desc标签的字段
		}

		value := field.Interface()
		switch fieldTyp.Name {
		case "CardType", "PayType", "ScanType":
			// 类型断言：检查是否实现了有 GetName() 方法的接口
			if enum, ok := value.(interface{ GetName() string }); ok {
				value = enum.GetName() // 直接调用方法，获取名称
			}
		case "TotalFee":
			var cent int64
			centStr := value.(string)
			cent, _ = strconv.ParseInt(centStr, 10, 64)
			value = fmt.Sprintf("%.2f元", float64(cent)/100.0)
		case "CreateTime":
			if timeStr, ok := value.(string); ok && len(timeStr) == 14 {
				t, err := time.ParseInLocation("20060102150405", timeStr, time.Local)
				if err == nil {
					value = t.Format("2006-01-02 15:04:05")
				}
			}
		case "OutTradeNo", "ChannelTradeNo", "RetriRefNo", "PayMsg", "TerminalTrace", "Reference":
			value = value.(string)
		default:
			continue
		}
		if descTag != "" && value != "" {
			sb.WriteString(fmt.Sprintf("- **%s** \t\t : %s \n", descTag, value))
			//sb.WriteString(fmt.Sprintf("%s\t：%v\n", descTag, value))
		}
	}

	// 发送到微信
	content := map[string]string{
		"content": sb.String(),
	}

	wxMsg := weixin.WHTxMessage{
		MsgType: "markdown",
		Content: content,
	}
	return wxMsg, nil
}
