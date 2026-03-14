package fuiou

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/labstack/echo/v4"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/dify"
	fuiouModel "github.com/risy007/yh-msg-gateway/internal/fuiou/model"
	"github.com/risy007/yh-msg-gateway/utils"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"net/http"
	"net/url"
	"sync"
	"time"
)

type (
	inParams struct {
		fx.In
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
		Logger    *zap.Logger
		DifySvc   *dify.DifyService
	}
	PushNotifyService struct {
		mu       sync.RWMutex
		log      *zap.SugaredLogger
		MchntKey string
		Timeout  time.Duration
		difySvc  *dify.DifyService
	}
)

func NewPushNotifyService(in inParams) (*PushNotifyService, error) {
	log := in.Logger.With(zap.Namespace("[PushNotifyService]")).Sugar()
	fuiouCfgGroup, err := in.CfgMgr.GetGroup("common", in.AppConfig.Env, "fuiou")
	if err != nil {
		return nil, fmt.Errorf("获取 fuiou 配置组失败: %w", err)
	}

	var fuiouConfig config.FuiouConfig
	if err := fuiouCfgGroup.Unmarshal(&fuiouConfig); err != nil {
		return nil, fmt.Errorf("解析 fuiou 配置失败: %w", err)
	}

	service := &PushNotifyService{
		MchntKey: fuiouConfig.MchntKey,
		Timeout:  time.Second * 5,
		log:      log,
		difySvc:  in.DifySvc,
	}

	fuiouCfgGroup.OnChange(func() {
		log.Info("Fuiou 配置已更新，正在应用变更...")
		var newConf config.FuiouConfig
		if err := fuiouCfgGroup.Unmarshal(&newConf); err != nil {
			log.Error("解析新 fuiou 配置失败", zap.Error(err))
			return
		}
		service.mu.Lock()
		service.MchntKey = newConf.MchntKey
		service.mu.Unlock()
		log.Info("Fuiou 配置已更新")
	})

	return service, nil
}

func (s *PushNotifyService) Start() error {
	return nil
}

func (s *PushNotifyService) Stop() error {
	return nil
}

func (s *PushNotifyService) genSignature(body []byte, key string) string {
	// 1. 转为字符串
	jsonStr := string(body)

	// 2. 删除 "shop_cd":"",（在开头 { 后面）
	jsonStr = strings.Replace(jsonStr, `"shop_cd":"",`, "", 1)

	// 3. 删除 "shop_name":"",（在开头 { 后面）
	jsonStr = strings.Replace(jsonStr, `"shop_name":"",`, "", 1)

	// 4. 删除 key_sign 字段（可能在任意位置）
	idx := strings.Index(jsonStr, `"key_sign":"`)
	if idx >= 0 {
		// 找到值的结束位置（下一个引号）
		end := idx + len(`"key_sign":"`)
		for end < len(jsonStr) && jsonStr[end] != '"' {
			end++
		}
		end++ // 跳过结尾的引号

		// 删除 key_sign 字段（包括值和可能的逗号）
		toRemove := jsonStr[idx:end]
		// 检查后面是否有逗号
		if end < len(jsonStr) && jsonStr[end] == ',' {
			toRemove = toRemove + ","
		}
		jsonStr = strings.Replace(jsonStr, toRemove, "", 1)
	}

	// 5. 删除最后的 } 和末尾多余的逗号
	jsonStr = strings.TrimSuffix(jsonStr, "}")
	jsonStr = strings.TrimSuffix(jsonStr, ",")

	s.log.Debugf("清理后的JSON字符串：[%s]", jsonStr)

	// 6. 拼接密钥并计算 MD5（直接拼接，不加任何符号）
	signStr := jsonStr + key
	s.log.Debugf("拼接 key 后的完整字符串：[%s]", signStr)
	s.log.Debugf("密钥：[%s], 长度：%d", key, len(key))

	hash := md5.Sum([]byte(signStr))
	calculatedSign := hex.EncodeToString(hash[:])
	s.log.Debugf("计算的MD5签名：[%s]", calculatedSign)

	return calculatedSign
}

func (s *PushNotifyService) HandlePushNotify(c echo.Context) error {
	encodedJSON := c.FormValue("req")
	if encodedJSON == "" {
		s.log.Warn("[HandlePushNotify] 请求参数 req 为空")
		return c.String(http.StatusBadRequest, "0")
	}

	decodedJSON, err := url.QueryUnescape(encodedJSON)
	if err != nil {
		s.log.Warn("[HandlePushNotify] URL解码失败", zap.Error(err))
		return c.String(http.StatusBadRequest, "0")
	}
	s.log.Debugf("decodedJSON: %s", decodedJSON)

	var pushData fuiouModel.PushNotify
	if err := json.Unmarshal([]byte(decodedJSON), &pushData); err != nil {
		s.log.Warn("[HandlePushNotify] JSON解析失败", zap.Error(err), zap.String("data", utils.TruncateString(decodedJSON, 512)))
		return c.String(http.StatusBadRequest, "0")
	}

	keySign := pushData.KeySign
	if keySign == "" {
		s.log.Warn("[HandlePushNotify] key_sign 为空")
		return c.String(http.StatusBadRequest, "0")
	}

	s.log.Debugf("接收到的 key_sign: [%s], 长度: %d", keySign, len(keySign))

	s.mu.RLock()
	mchntKey := s.MchntKey
	s.mu.RUnlock()

	s.log.Debugf("使用的 MchntKey: [%s], 长度: %d", mchntKey, len(mchntKey))

	calcSignature := s.genSignature([]byte(decodedJSON), mchntKey)
	s.log.Debugf("计算的 signature: [%s]", calcSignature)

	if !strings.EqualFold(keySign, calcSignature) {
		s.log.Error("[HandlePushNotify] 验签失败",
			zap.String("received", keySign),
			zap.String("calculated", calcSignature),
			zap.String("body", decodedJSON))
		return c.String(http.StatusForbidden, "0")
	}

	s.log.Info("[HandlePushNotify] 验签成功", zap.String("out_trade_no", pushData.OutTradeNo))

	errCh := make(chan error, 1)
	go func(errCh chan<- error) {
		if s.difySvc != nil {
			// 使用局部变量避免数据竞争
			difyErr := s.difySvc.HandleFuiouNotify(pushData)
			if difyErr != nil {
				s.log.Error("[HandlePushNotify] 调用 Dify 处理失败", zap.Error(difyErr))
			} else {
				s.log.Info("[HandlePushNotify] 已提交到 Dify 处理")
			}
			errCh <- difyErr
		} else {
			s.log.Warn("[HandlePushNotify] DifySvc 未初始化")
			errCh <- nil
		}
	}(errCh)

	select {
	case err := <-errCh:
		if err != nil {
			return c.String(http.StatusInternalServerError, "0")
		}
	case <-time.After(s.Timeout):
		s.log.Error("[HandlePushNotify] Dify 处理超时")
		return c.String(http.StatusGatewayTimeout, "0")
	}

	return c.String(http.StatusOK, "1")
}
