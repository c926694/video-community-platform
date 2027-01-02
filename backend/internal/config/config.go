package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/spf13/viper"
)

// Config 聚合在线服务与后台 Worker 所需的全部运行配置。
type Config struct {
	Social   Social   `mapstructure:"social"`   // 社交动态分发阈值等配置
	App      App      `mapstructure:"app"`      // 应用节点、监听地址与优雅停机配置
	MySQL    MySQL    `mapstructure:"mysql"`    // MySQL 数据库连接与连接池配置
	Redis    Redis    `mapstructure:"redis"`    // Redis 连接配置
	MinIO    MinIO    `mapstructure:"minio"`    // MinIO 对象存储连接与预签名配置
	RocketMQ RocketMQ `mapstructure:"rocketmq"` // RocketMQ NameServer 地址配置
	JWT      JWT      `mapstructure:"jwt"`      // JWT 签名密钥与双 Token 有效期配置
	FFmpeg   FFmpeg   `mapstructure:"ffmpeg"`   // FFmpeg 转码工具与工作目录配置
	Upload   Upload   `mapstructure:"upload"`   // 上传任务过期清理配置
}

// Social 定义社交模块相关运行参数。
type Social struct {
	FanoutThreshold int `mapstructure:"fanout_threshold" validate:"gte=1"` // 动态写扩散切换为读扩散的粉丝数阈值
}

// App 定义进程基础标识、监听地址与优雅停机参数。
type App struct {
	NodeID          int64         `mapstructure:"node_id" validate:"gte=0,lte=1023"`        // Snowflake 节点编号（0-1023）
	TrustedProxies  []string      `mapstructure:"trusted_proxies" validate:"dive,ip|cidr"`  // 受信任反向代理 IP 或 CIDR 列表
	Mode            string        `mapstructure:"mode" validate:"oneof=debug release test"` // 运行模式（debug / release / test）
	HTTPAddr        string        `mapstructure:"http_addr" validate:"listenaddr"`          // 在线服务 HTTP 监听地址
	WorkerHTTPAddr  string        `mapstructure:"worker_http_addr" validate:"listenaddr"`   // Worker 健康检查与指标监听地址
	ShutdownTimeout time.Duration `mapstructure:"shutdown_timeout" validate:"gt=0"`         // 优雅停机最大等待时长
}

// MySQL 定义数据库连接地址与连接池参数。
type MySQL struct {
	Addr            string        `mapstructure:"addr" validate:"endpoint"`           // MySQL 服务地址（host:port）
	User            string        `mapstructure:"user" validate:"required"`           // 数据库用户名
	Password        string        `mapstructure:"password"`                           // 数据库密码
	Database        string        `mapstructure:"database" validate:"required"`       // 目标业务库名
	ConnectTimeout  time.Duration `mapstructure:"connect_timeout" validate:"gt=0"`    // 建连超时时长
	MaxOpenConns    int           `mapstructure:"max_open_conns" validate:"gte=1"`    // 最大打开连接数
	MaxIdleConns    int           `mapstructure:"max_idle_conns" validate:"gte=1"`    // 最大空闲连接数
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime" validate:"gt=0"`  // 单连接最大复用生命周期
	ConnMaxIdleTime time.Duration `mapstructure:"conn_max_idle_time" validate:"gt=0"` // 空闲连接最大存活时长
}

// Redis 定义 Redis 客户端接入参数。
type Redis struct {
	Addr     string `mapstructure:"addr" validate:"endpoint"` // Redis 服务地址（host:port）
	Username string `mapstructure:"username"`                 // ACL 用户名（可选）
	Password string `mapstructure:"password"`                 // 访问密码（可选）
	DB       int    `mapstructure:"db" validate:"gte=0"`      // 逻辑数据库编号
}

// MinIO 定义对象存储内网访问与公网预签名端点配置。
type MinIO struct {
	Endpoint       string `mapstructure:"endpoint" validate:"endpoint"`                  // 后端访问 MinIO 的内网端点
	PublicEndpoint string `mapstructure:"public_endpoint" validate:"omitempty,endpoint"` // 签发给浏览器直传的公网端点
	PublicSecure   bool   `mapstructure:"public_secure"`                                 // 公网预签名 URL 是否使用 HTTPS
	AccessKey      string `mapstructure:"access_key" validate:"required"`                // 访问密钥 ID
	SecretKey      string `mapstructure:"secret_key" validate:"required"`                // 访问密钥 Secret
	Bucket         string `mapstructure:"bucket" validate:"required"`                    // 默认业务存储桶名称
	Secure         bool   `mapstructure:"secure"`                                        // 内网连接是否启用 TLS
}

// RocketMQ 定义消息队列集群接入参数。
type RocketMQ struct {
	NameServers []string `mapstructure:"name_servers" validate:"min=1,dive,endpoint"` // RocketMQ NameServer 地址列表
}

// JWT 定义访问令牌与刷新令牌的签发校验参数。
type JWT struct {
	Issuer     string        `mapstructure:"issuer" validate:"required"`               // Token 签发者标识
	Secret     string        `mapstructure:"secret" validate:"min=32"`                 // HMAC 签名密钥（不少于 32 字节）
	AccessTTL  time.Duration `mapstructure:"access_ttl" validate:"gte=1000000000"`     // Access Token 有效期
	RefreshTTL time.Duration `mapstructure:"refresh_ttl" validate:"gtfield=AccessTTL"` // Refresh Token 有效期
}

// FFmpeg 定义视频探测与多清晰度转码运行参数。
type FFmpeg struct {
	Binary      string        `mapstructure:"binary" validate:"required"`       // ffmpeg 可执行文件路径
	ProbeBinary string        `mapstructure:"probe_binary" validate:"required"` // ffprobe 可执行文件路径
	WorkDir     string        `mapstructure:"work_dir" validate:"required"`     // 转码临时工作目录
	TaskTimeout time.Duration `mapstructure:"task_timeout" validate:"gt=0"`     // 单分 P 转码基础超时时间
}

// Upload 定义废弃上传任务后台清理参数。
type Upload struct {
	CleanupInterval  time.Duration `mapstructure:"cleanup_interval" validate:"gt=0"`             // 清理任务执行周期
	TaskExpireAfter  time.Duration `mapstructure:"task_expire_after" validate:"gt=0"`            // 未完成上传任务过期时长
	CleanupBatchSize int           `mapstructure:"cleanup_batch_size" validate:"gte=1,lte=1000"` // 单批扫描清理的任务上限
}

// Load 从指定 YAML 文件加载配置，合并 BILIBILI_ 前缀环境变量并执行完整参数校验。
func Load(path string) (Config, error) {
	// 1. 初始化 Viper 配置文件路径、环境变量映射与合理默认值。
	v := viper.NewWithOptions(viper.ExperimentalBindStruct())
	v.SetConfigType("yaml")
	v.SetConfigFile(path)
	v.SetEnvPrefix("BILIBILI")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AllowEmptyEnv(true)
	v.AutomaticEnv()
	v.SetDefault("app.worker_http_addr", "127.0.0.1:8081")
	v.SetDefault("mysql.max_open_conns", 60)
	v.SetDefault("mysql.max_idle_conns", 60)
	v.SetDefault("mysql.conn_max_lifetime", "15m")
	v.SetDefault("mysql.conn_max_idle_time", "5m")
	v.SetDefault("social.fanout_threshold", 5000)
	v.SetDefault("ffmpeg.task_timeout", "10m")
	v.SetDefault("upload.cleanup_interval", "1h")
	v.SetDefault("upload.task_expire_after", "24h")
	v.SetDefault("upload.cleanup_batch_size", 100)

	// 2. 读取并严格反序列化配置结构体，补齐默认公网端点并校验全部约束。
	if err := v.ReadInConfig(); err != nil {
		return Config{}, fmt.Errorf("读取配置文件 %q: %w", path, err)
	}
	var cfg Config
	if err := v.UnmarshalExact(&cfg); err != nil {
		return Config{}, fmt.Errorf("解析配置文件 %q: %w", path, err)
	}
	if cfg.MinIO.PublicEndpoint == "" {
		cfg.MinIO.PublicEndpoint = cfg.MinIO.Endpoint
	}
	if err := validate(cfg); err != nil {
		return Config{}, fmt.Errorf("校验配置文件 %q: %w", path, err)
	}
	return cfg, nil
}

// validate 注册监听地址与网络端点校验器并对配置结构体执行字段校验。
func validate(cfg Config) error {
	check := validator.New()
	if err := check.RegisterValidation("listenaddr", func(field validator.FieldLevel) bool {
		return validAddress(field.Field().String(), true)
	}); err != nil {
		return err
	}
	if err := check.RegisterValidation("endpoint", func(field validator.FieldLevel) bool {
		return validAddress(field.Field().String(), false)
	}); err != nil {
		return err
	}
	return check.Struct(cfg)
}

// validAddress 校验 host:port 地址合法性，listen 为 true 时允许空 host 或 0 端口。
func validAddress(address string, listen bool) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (!listen && host == "") {
		return false
	}
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && (listen || number != 0)
}
