package middlewares

import (
	"fmt"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"net"
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	ipWhitelistInParams struct {
		fx.In
		AppConfig *config.AppConfig
		Logger    *zap.Logger
		Handler   *httphandler.HttpHandler
		CfgMgr    *config.ConfigManager
	}

	IPWhitelistMiddleware struct {
		handler     *httphandler.HttpHandler
		log         *zap.Logger
		enabled     bool
		allowedIPs  []net.IP
		allowedNets []*net.IPNet
	}
)

// NewIPWhitelistMiddleware 创建中间件
func NewIPWhitelistMiddleware(in ipWhitelistInParams) (*IPWhitelistMiddleware, error) {
	logger := in.Logger.With(zap.Namespace("[echo.IPWhitelistMiddleware]"))
	ipWhiteListCfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "ipwhitelist")
	if err != nil {
		return nil, fmt.Errorf("获取 IP 白名单配置组失败: %w", err)
	}
	ipWhiteListCfgGroup.OnChange(func() {
		logger.Info("配置已更新，请更新模块参数！")
	})
	// 反序列化到结构体
	var ipwhitelistConfig config.IpWhiteListConfig
	if err := ipWhiteListCfgGroup.Unmarshal(&ipwhitelistConfig); err != nil {
		logger.Warn("解析配置失败", zap.Error(err))
	}

	mw := &IPWhitelistMiddleware{
		handler: in.Handler,
		log:     logger,
		enabled: ipwhitelistConfig.Enabled,
	}

	// 如果未启用，跳过解析
	if !mw.enabled {
		logger.Info("IP白名单未启用")
		return mw, nil
	}

	// 解析白名单
	ips, nets, err := parseWhitelist(ipwhitelistConfig.WhiteList)
	if err != nil {
		logger.Error("解析白名单失败", zap.Error(err))
		return nil, fmt.Errorf("解析IP白名单失败: %w", err)
	}

	mw.allowedIPs = ips
	mw.allowedNets = nets

	logger.Info("IP白名单初始化完成",
		zap.Int("ip_count", len(ips)),
		zap.Int("cidr_count", len(nets)),
		zap.Strings("whitelist", ipwhitelistConfig.WhiteList))

	return mw, nil
}

// parseWhitelist 解析IP和CIDR
func parseWhitelist(whitelist []string) ([]net.IP, []*net.IPNet, error) {
	var ips []net.IP
	var nets []*net.IPNet

	for idx, item := range whitelist {
		// 尝试解析为单个IP
		if ip := net.ParseIP(item); ip != nil {
			ips = append(ips, ip)
			continue
		}

		// 尝试解析为CIDR
		if _, ipNet, err := net.ParseCIDR(item); err == nil {
			nets = append(nets, ipNet)
			continue
		}

		// 解析失败
		return nil, nil, fmt.Errorf("第 %d 个条目无效: %s（既不是有效IP也不是CIDR）", idx+1, item)
	}

	return ips, nets, nil
}

// core 返回中间件函数
func (m *IPWhitelistMiddleware) core() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			// 如果未启用，直接跳过
			if !m.enabled {
				return next(c)
			}

			// 如果白名单为空，跳过检查（防止误拦截）
			if len(m.allowedIPs) == 0 && len(m.allowedNets) == 0 {
				m.log.Warn("IP白名单已启用但未配置任何IP/CIDR")
				return next(c)
			}

			// 获取客户端真实IP
			clientIP := m.getClientIP(c)
			if clientIP == nil {
				m.log.Warn("无法解析客户端IP",
					zap.String("remote_addr", c.Request().RemoteAddr),
					zap.String("path", c.Path()))
				return c.JSON(http.StatusForbidden, map[string]string{
					"error": "访问被拒绝：无法解析客户端IP地址",
				})
			}

			// 检查IP是否在白名单中
			if !m.isIPAllowed(clientIP) {
				m.log.Warn("IP不在白名单中",
					zap.String("client_ip", clientIP.String()),
					zap.String("path", c.Path()),
					zap.String("method", c.Request().Method))
				return c.JSON(http.StatusForbidden, map[string]string{
					"error": "访问被拒绝：IP地址不在白名单中",
				})
			}

			// 记录调试日志
			m.log.Debug("IP白名单检查通过",
				zap.String("client_ip", clientIP.String()),
				zap.String("path", c.Path()))

			return next(c)
		}
	}
}

// getClientIP 获取客户端真实IP（支持代理）
func (m *IPWhitelistMiddleware) getClientIP(c echo.Context) net.IP {
	// 1. 检查X-Forwarded-For（最优先）
	if xff := c.Request().Header.Get("X-Forwarded-For"); xff != "" {
		// 取第一个IP（客户端真实IP）
		ipStr := strings.Split(xff, ",")[0]
		ipStr = strings.TrimSpace(ipStr)
		if ip := net.ParseIP(ipStr); ip != nil {
			return ip
		}
	}

	// 2. 检查X-Real-IP
	if xri := c.Request().Header.Get("X-Real-IP"); xri != "" {
		if ip := net.ParseIP(xri); ip != nil {
			return ip
		}
	}

	// 3. 从RemoteAddr解析
	remoteAddr := c.Request().RemoteAddr
	if remoteAddr != "" {
		host, _, err := net.SplitHostPort(remoteAddr)
		if err != nil {
			// 如果无法解析端口，直接尝试解析整个字符串
			return net.ParseIP(remoteAddr)
		}
		return net.ParseIP(host)
	}

	return nil
}

// isIPAllowed 检查IP是否在白名单（支持单IP和CIDR）
func (m *IPWhitelistMiddleware) isIPAllowed(ip net.IP) bool {
	// 检查单IP列表
	for _, allowed := range m.allowedIPs {
		if allowed.Equal(ip) {
			return true
		}
	}

	// 检查CIDR网段
	for _, net := range m.allowedNets {
		if net.Contains(ip) {
			return true
		}
	}

	return false
}

// Setup 注册中间件（在 fx 中自动调用）
func (m *IPWhitelistMiddleware) Setup() {
	if !m.enabled {
		m.log.Info("跳过IP白名单中间件注册（未启用）")
		return
	}

	m.log.Info("注册IP白名单中间件")
	m.handler.Engine.Use(m.core())
}
