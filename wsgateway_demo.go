// Package main 实现一个零依赖的「WebSocket ⇄ SSE / HTTP 长轮询」协议转换网关。
//
// 该文件是一个可独立运行的示例程序（`go run ./wsgateway_demo.go -help`），
// 不依赖本仓库任何内部包，也不使用第三方 WebSocket 库。它把三件事情放在一起：
//
//  1. 一套手写的 RFC 6455 WebSocket 服务端 + 客户端（握手、掩码、分片、
//     控制帧、关闭码、心跳、写超时）。
//  2. 三类上游适配器：SSE（Server-Sent Events）订阅端、HTTP 长轮询拉取端、
//     以及 WebSocket 客户端桥接端，都支持断线重连、指数退避、
//     Last-Event-ID / cursor 续传。
//  3. 一个协议转换与分发中枢：把上游事件归一化成统一的 Event 信封，
//     经过过滤器 / 重命名 / 脱敏 / 去重 / 限速等转换管道，再按 topic
//     订阅关系扇出到下游；断线重连的客户端可以用 lastSeq 补发丢失的事件。
//  4. 多种下游形态：WebSocket（双向控制 + 推送）、SSE（浏览器 EventSource
//     直接消费）、NDJSON 拉取（脚本 / 批处理），三者共享同一份事件流与
//     同一套 seq 语义。
//
// 运行方式：
//
//	go run ./wsgateway_demo.go                     # 启动网关，默认监听 :8790
//	go run ./wsgateway_demo.go -demo                # 同时启动内置的 SSE 与长轮询演示上游
//	go run ./wsgateway_demo.go -selftest            # 只跑内置自检（不监听端口）
//	go run ./wsgateway_demo.go -addr :0 -demo       # 随机端口，便于本机联调
//	go run ./wsgateway_demo.go -token s3cret        # 下游握手要求 Bearer 令牌
//
// 控制协议（下游 WebSocket 文本帧，JSON）：
//
//	{"op":"subscribe","topics":["build.*","alert.#"],"lastSeq":0}
//	{"op":"unsubscribe","topics":["build.*"]}
//	{"op":"ping","ts":1700000000000}
//	{"op":"publish","topic":"demo.tick","data":{"n":1}}
//	{"op":"ack","seq":42}
//	{"op":"stats"}
//
// 服务端下行：
//
//	{"op":"welcome","session":"...","serverSeq":123,"heartbeatMs":15000}
//	{"op":"subscribed","topics":[...],"matched":3}
//	{"op":"event","seq":124,"id":"...","topic":"build.done","type":"event","time":"...","data":{...}}
//	{"op":"pong","ts":...}
//	{"op":"resync","from":119,"reason":"backpressure"}
//	{"op":"error","code":4001,"message":"..."}
//	{"op":"stats","sessions":3,"subscribed":5,"...":0}
//
// 其它下游端点：
//
//	GET /api/sse?since=0&topics=a.#       SSE 长连接（支持 Last-Event-ID 续传）
//	GET /api/events?since=0&limit=200     NDJSON 批量拉取（按 seq 增量）
//	POST /api/publish                     注入事件
//	GET /healthz                          健康检查（含各上游连接状态）
//	GET /metrics                          Prometheus 指标
package main

import (
	"bufio"
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	mathrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ============================================================================
// 第 0 节：版本与全局常量
// ============================================================================

const (
	// programName 出现在日志、User-Agent、指标前缀里。
	programName = "wsgateway-demo"
	// programVersion 仅用于 /healthz 与握手响应头。
	programVersion = "1.0.0"

	// websocketGUID 是 RFC 6455 规定的握手魔术字符串。
	websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	// maxControlPayload 是控制帧负载上限（RFC 6455 §5.5）。
	maxControlPayload = 125

	// 默认下行队列长度；队列满时触发背压策略。
	defaultSendQueue = 256
	// 默认补发缓冲的事件条数。
	defaultReplaySize = 2048
	// 默认补发缓冲的保留时长。
	defaultReplayTTL = 10 * time.Minute
	// 默认心跳间隔。
	defaultHeartbeat = 15 * time.Second
	// 默认空闲超时（超过该时长没有任何客户端帧就关闭）。
	defaultIdleTimeout = 90 * time.Second
	// 默认单帧最大负载。
	defaultMaxFramePayload = 1 << 20 // 1 MiB
	// 默认单条消息（分片重组后）最大长度。
	defaultMaxMessageSize = 8 << 20 // 8 MiB
	// 默认写超时。
	defaultWriteTimeout = 10 * time.Second
	// 默认握手超时。
	defaultHandshakeTimeout = 10 * time.Second
	// 默认上游重连初始退避。
	defaultBackoffMin = 500 * time.Millisecond
	// 默认上游重连最大退避。
	defaultBackoffMax = 30 * time.Second
	// 默认 HTTP 客户端超时（SSE 单独不设总超时，用 dial 超时）。
	defaultDialTimeout = 10 * time.Second
	// 默认统计快照间隔。
	defaultStatsInterval = 30 * time.Second
)

// 关闭码（RFC 6455 §7.4.1 以及应用自定义段 4000-4999）。
const (
	closeNormal          = 1000
	closeGoingAway       = 1001
	closeProtocolError   = 1002
	closeUnsupportedData = 1003
	closeNoStatus        = 1005
	closeAbnormal        = 1006
	closeInvalidPayload  = 1007
	closePolicyViolation = 1008
	closeMessageTooBig   = 1009
	closeInternalError   = 1011

	// 应用自定义：4000-4999 为私有范围。
	closeAuthRequired    = 4001
	closeBadSubscription = 4002
	closeBackpressure    = 4003
	closeShutdown        = 4004
)

// 操作码（RFC 6455 §5.2）。
const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// 错误码：出现在 {"op":"error"} 下行帧里。
const (
	errCodeBadRequest    = 4000
	errCodeUnknownOp     = 4001
	errCodeBadTopic      = 4002
	errCodeTooManySubs   = 4003
	errCodePublishDenied = 4004
	errCodePayloadTooBig = 4005
	errCodeInternal      = 4006
	errCodeRateLimited   = 4007
)

// ============================================================================
// 第 1 节：配置
// ============================================================================

// UpstreamKind 标识上游适配器的类型。
type UpstreamKind string

const (
	// UpstreamSSE 表示以 Server-Sent Events 方式订阅上游。
	UpstreamSSE UpstreamKind = "sse"
	// UpstreamLongPoll 表示以 HTTP 长轮询方式拉取上游。
	UpstreamLongPoll UpstreamKind = "longpoll"
	// UpstreamWS 表示以 WebSocket 客户端身份订阅上游。
	UpstreamWS UpstreamKind = "ws"
	// UpstreamStatic 表示由网关内部（/api/publish 或演示器）直接投递的事件源。
	UpstreamStatic UpstreamKind = "static"
)

// UpstreamSpec 描述一个上游数据源。
type UpstreamSpec struct {
	// Name 是上游唯一标识，会写进 Event.Source。
	Name string
	// Kind 是适配器类型。
	Kind UpstreamKind
	// URL 是 SSE 或长轮询的地址；static 源为空。
	URL string
	// Headers 是附加请求头（鉴权、租户标识等）。
	Headers map[string]string
	// Topic 是上游默认 topic。若为空，则要求上游事件自带 topic。
	Topic string
	// TopicPrefix 会拼接到上游事件 topic 前面，便于多源隔离。
	TopicPrefix string
	// PollInterval 仅对 longpoll 生效：两次请求之间的最小间隔。
	PollInterval time.Duration
	// CursorParam / CursorField 仅对 longpoll 生效：
	// CursorParam 是请求参数名（默认 cursor），CursorField 是响应里游标字段名（默认 cursor）。
	CursorParam string
	CursorField string
	// ItemsField 是长轮询响应里数组字段名（默认 items）。
	ItemsField string
	// MaxBatch 是长轮询单次请求条数上限（默认 100）。
	MaxBatch int
	// Enabled 为 false 时跳过该上游。
	Disabled bool
}

// Config 是网关全部可调参数。
type Config struct {
	Addr     string
	Path     string
	Demo     bool
	LogLevel slog.Level

	Heartbeat         time.Duration
	IdleTimeout       time.Duration
	WriteTimeout      time.Duration
	HandshakeTimeout  time.Duration
	MaxFramePayload   int64
	MaxMessageSize    int64
	SendQueue         int
	MaxSessions       int
	MaxSubsPerSession int
	MaxTopicLen       int
	MaxPublishBytes   int
	AllowPublish      bool
	// Tokens 非空时，下游握手必须携带其中之一
	// （Authorization: Bearer <t> / X-Auth-Token / ?token=<t>）。
	Tokens []string
	// MaxClientMsgPerSec 是单个会话每秒允许上行的控制消息数。
	MaxClientMsgPerSec int

	ReplaySize int
	ReplayTTL  time.Duration

	BackoffMin  time.Duration
	BackoffMax  time.Duration
	DialTimeout time.Duration

	AllowedOrigins []string
	Upstreams      []UpstreamSpec
	EnableMetrics  bool
	EnableDebugAPI bool
	StatsInterval  time.Duration
}

// DefaultConfig 返回一份可直接运行的配置。
func DefaultConfig() *Config {
	return &Config{
		Addr:               ":8790",
		Path:               "/ws",
		LogLevel:           slog.LevelInfo,
		Heartbeat:          defaultHeartbeat,
		IdleTimeout:        defaultIdleTimeout,
		WriteTimeout:       defaultWriteTimeout,
		HandshakeTimeout:   defaultHandshakeTimeout,
		MaxFramePayload:    defaultMaxFramePayload,
		MaxMessageSize:     defaultMaxMessageSize,
		SendQueue:          defaultSendQueue,
		MaxSessions:        20000,
		MaxSubsPerSession:  512,
		MaxTopicLen:        256,
		MaxPublishBytes:    256 << 10,
		AllowPublish:       true,
		MaxClientMsgPerSec: 200,
		ReplaySize:         defaultReplaySize,
		ReplayTTL:          defaultReplayTTL,
		BackoffMin:         defaultBackoffMin,
		BackoffMax:         defaultBackoffMax,
		DialTimeout:        defaultDialTimeout,
		EnableMetrics:      true,
		EnableDebugAPI:     true,
		StatsInterval:      defaultStatsInterval,
	}
}

// Validate 检查配置合法性，返回第一个错误。
func (c *Config) Validate() error {
	if c.Addr == "" {
		return errors.New("addr 不能为空")
	}
	if !strings.HasPrefix(c.Path, "/") {
		return fmt.Errorf("path 必须以 / 开头：%q", c.Path)
	}
	if c.Heartbeat <= 0 {
		return errors.New("heartbeat 必须大于 0")
	}
	if c.IdleTimeout <= c.Heartbeat {
		return errors.New("idleTimeout 必须大于 heartbeat")
	}
	if c.SendQueue <= 0 {
		return errors.New("sendQueue 必须大于 0")
	}
	if c.MaxFramePayload <= 0 || c.MaxMessageSize < c.MaxFramePayload {
		return errors.New("maxFramePayload/maxMessageSize 配置非法")
	}
	if c.ReplaySize < 0 {
		return errors.New("replaySize 不能为负")
	}
	if c.BackoffMin <= 0 || c.BackoffMax < c.BackoffMin {
		return errors.New("backoff 配置非法")
	}
	if c.MaxSessions <= 0 {
		return errors.New("maxSessions 必须大于 0")
	}
	if c.MaxClientMsgPerSec <= 0 {
		return errors.New("maxClientMsgPerSec 必须大于 0")
	}
	seen := make(map[string]struct{}, len(c.Upstreams))
	for i, u := range c.Upstreams {
		if u.Disabled {
			continue
		}
		if u.Name == "" {
			return fmt.Errorf("upstream[%d] 缺少 name", i)
		}
		if _, dup := seen[u.Name]; dup {
			return fmt.Errorf("upstream 名称重复：%q", u.Name)
		}
		seen[u.Name] = struct{}{}
		switch u.Kind {
		case UpstreamSSE, UpstreamLongPoll, UpstreamWS:
			if u.URL == "" {
				return fmt.Errorf("upstream %q 缺少 url", u.Name)
			}
			if _, err := url.Parse(u.URL); err != nil {
				return fmt.Errorf("upstream %q url 非法：%w", u.Name, err)
			}
		case UpstreamStatic:
			if u.URL != "" {
				return fmt.Errorf("static upstream %q 不应设置 url", u.Name)
			}
		default:
			return fmt.Errorf("upstream %q 类型未知：%q", u.Name, u.Kind)
		}
	}
	return nil
}

// ============================================================================
// 第 2 节：日志
// ============================================================================

// newLogger 根据级别构造结构化日志器。
func newLogger(level slog.Level, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	h := slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				if t, ok := a.Value.Any().(time.Time); ok {
					a.Value = slog.StringValue(t.Format("15:04:05.000"))
				}
			}
			return a
		},
	})
	return slog.New(h).With("app", programName, "ver", programVersion)
}

// ============================================================================
// 第 3 节：指标（Prometheus 文本格式）
// ============================================================================

// metrics 是一组原子计数器与仪表，渲染成 Prometheus text 格式。
//
// 这里不引第三方库，一方面保持零依赖，另一方面这套指标足以覆盖
// 「连接数、上下行消息数、背压次数、上游重连次数、补发次数」这些关键信号。
type metrics struct {
	sessionsActive     atomic.Int64
	sessionsTotal      atomic.Int64
	framesIn           atomic.Int64
	framesOut          atomic.Int64
	messagesIn         atomic.Int64
	messagesOut        atomic.Int64
	bytesIn            atomic.Int64
	bytesOut           atomic.Int64
	droppedEvents      atomic.Int64
	replayedEvents     atomic.Int64
	pingSent           atomic.Int64
	pongRecv           atomic.Int64
	protocolErrors     atomic.Int64
	closedByClient     atomic.Int64
	closedByServer     atomic.Int64
	upstreamEvents     atomic.Int64
	upstreamErrors     atomic.Int64
	upstreamReconnects atomic.Int64
	pubSubDropped      atomic.Int64
	handshakeOK        atomic.Int64
	handshakeFail      atomic.Int64
	subscribes         atomic.Int64
	unsubscribes       atomic.Int64
	transformDropped   atomic.Int64
	startedAt          time.Time
}

func newMetrics() *metrics {
	return &metrics{startedAt: time.Now()}
}

// metricPrefix 返回符合 Prometheus 命名规范的指标前缀。
//
// Prometheus 的指标名只允许字母、数字与下划线，因此 programName 里的
// 连字符必须替换掉，否则抓取端会直接报错。
func metricPrefix() string {
	return strings.NewReplacer("-", "_", ".", "_", " ", "_").Replace(programName) + "_"
}

// Render 输出 Prometheus 兼容的文本格式。
func (m *metrics) Render(w io.Writer) error {
	var b bytes.Buffer
	writeGauge := func(name, help string, v int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	writeCounter := func(name, help string, v int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	p := metricPrefix()
	writeGauge(p+"sessions_active", "当前活跃的 WebSocket 会话数", m.sessionsActive.Load())
	writeCounter(p+"sessions_total", "累计建立过的 WebSocket 会话数", m.sessionsTotal.Load())
	writeCounter(p+"frames_in_total", "累计接收的 WebSocket 帧数", m.framesIn.Load())
	writeCounter(p+"frames_out_total", "累计发送的 WebSocket 帧数", m.framesOut.Load())
	writeCounter(p+"messages_in_total", "累计接收的完整消息数", m.messagesIn.Load())
	writeCounter(p+"messages_out_total", "累计发送的完整消息数", m.messagesOut.Load())
	writeCounter(p+"bytes_in_total", "累计接收字节数", m.bytesIn.Load())
	writeCounter(p+"bytes_out_total", "累计发送字节数", m.bytesOut.Load())
	writeCounter(p+"dropped_events_total", "因背压丢弃的下行事件数", m.droppedEvents.Load())
	writeCounter(p+"replayed_events_total", "重连补发的事件数", m.replayedEvents.Load())
	writeCounter(p+"ping_total", "累计发送的 ping 帧数", m.pingSent.Load())
	writeCounter(p+"pong_total", "累计收到的 pong 帧数", m.pongRecv.Load())
	writeCounter(p+"protocol_errors_total", "WebSocket 协议错误次数", m.protocolErrors.Load())
	writeCounter(p+"closed_by_client_total", "客户端主动关闭次数", m.closedByClient.Load())
	writeCounter(p+"closed_by_server_total", "服务端主动关闭次数", m.closedByServer.Load())
	writeCounter(p+"upstream_events_total", "上游投递的事件数", m.upstreamEvents.Load())
	writeCounter(p+"upstream_errors_total", "上游错误次数", m.upstreamErrors.Load())
	writeCounter(p+"upstream_reconnects_total", "上游重连次数", m.upstreamReconnects.Load())
	writeCounter(p+"pubsub_dropped_total", "中枢发布时无订阅者而被丢弃的事件数", m.pubSubDropped.Load())
	writeCounter(p+"handshake_ok_total", "成功握手次数", m.handshakeOK.Load())
	writeCounter(p+"handshake_fail_total", "失败握手次数", m.handshakeFail.Load())
	writeCounter(p+"subscribes_total", "订阅请求次数", m.subscribes.Load())
	writeCounter(p+"unsubscribes_total", "退订请求次数", m.unsubscribes.Load())
	writeCounter(p+"transform_dropped_total", "被转换管道过滤掉的事件数", m.transformDropped.Load())
	writeGauge(p+"uptime_seconds", "进程运行秒数", int64(time.Since(m.startedAt).Seconds()))
	_, err := w.Write(b.Bytes())
	return err
}

// ============================================================================
// 第 4 节：统一事件信封与编解码
// ============================================================================

// Event 是网关内部的归一化事件信封。
//
// 上游无论来自 SSE 还是长轮询，都会被映射成这个结构；下游无论是 WebSocket
// 文本帧还是调试接口，也都用这个结构序列化。这样转换逻辑只需要写一次。
type Event struct {
	Seq    uint64            `json:"seq"`
	ID     string            `json:"id,omitempty"`
	Topic  string            `json:"topic"`
	Type   string            `json:"type"`
	Source string            `json:"source,omitempty"`
	Time   time.Time         `json:"time"`
	Data   json.RawMessage   `json:"data,omitempty"`
	Meta   map[string]string `json:"meta,omitempty"`
}

// Clone 返回事件的浅拷贝；Meta 与 Data 会被复制，避免下游修改污染补发缓冲。
func (e Event) Clone() Event {
	out := e
	if e.Data != nil {
		out.Data = append(json.RawMessage(nil), e.Data...)
	}
	if e.Meta != nil {
		out.Meta = make(map[string]string, len(e.Meta))
		for k, v := range e.Meta {
			out.Meta[k] = v
		}
	}
	return out
}

// Validate 校验事件最小必填字段。
func (e Event) Validate(maxTopicLen int) error {
	if e.Topic == "" {
		return errors.New("topic 不能为空")
	}
	if len(e.Topic) > maxTopicLen {
		return fmt.Errorf("topic 过长：%d > %d", len(e.Topic), maxTopicLen)
	}
	for i := 0; i < len(e.Topic); i++ {
		c := e.Topic[i]
		ok := c == '.' || c == '-' || c == '_' || c == ':' || c == '/' ||
			(c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !ok {
			return fmt.Errorf("topic 含非法字符 %q", c)
		}
	}
	if e.Type == "" {
		e.Type = "event"
	}
	if len(e.Data) > 0 && !json.Valid(e.Data) {
		return errors.New("data 不是合法 JSON")
	}
	return nil
}

// Codec 定义事件与字节流之间的编码方式。
//
// 网关同时支持两种下行编码：
//   - CodecJSON：每条消息一个完整 JSON 对象（默认，WebSocket 友好）；
//   - CodecNDJSON：每个事件一行 JSON（便于落盘 / 管道处理）。
type Codec string

const (
	// CodecJSON 表示一个事件一个 JSON 对象。
	CodecJSON Codec = "json"
	// CodecNDJSON 表示一个事件一行 JSON。
	CodecNDJSON Codec = "ndjson"
)

// EncodeEvent 按编码方式把一个事件序列化成字节。
func EncodeEvent(c Codec, e Event) ([]byte, error) {
	switch c {
	case "", CodecJSON:
		return json.Marshal(e)
	case CodecNDJSON:
		b, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		return append(b, '\n'), nil
	default:
		return nil, fmt.Errorf("未知编码：%q", c)
	}
}

// DecodeEvents 解析一段字节流里的一个或多个事件。
//
// JSON 编码要求刚好一个对象；NDJSON 允许任意多行，空行会被忽略。
func DecodeEvents(c Codec, raw []byte) ([]Event, error) {
	switch c {
	case "", CodecJSON:
		var e Event
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("解析 JSON 事件失败：%w", err)
		}
		return []Event{e}, nil
	case CodecNDJSON:
		var out []Event
		sc := bufio.NewScanner(bytes.NewReader(raw))
		sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
		line := 0
		for sc.Scan() {
			line++
			b := bytes.TrimSpace(sc.Bytes())
			if len(b) == 0 {
				continue
			}
			var e Event
			if err := json.Unmarshal(b, &e); err != nil {
				return nil, fmt.Errorf("第 %d 行解析失败：%w", line, err)
			}
			out = append(out, e)
		}
		if err := sc.Err(); err != nil {
			return nil, err
		}
		return out, nil
	default:
		return nil, fmt.Errorf("未知编码：%q", c)
	}
}

// ============================================================================
// 第 5 节：topic 匹配（支持 * 单段与 # 多段通配）
// ============================================================================

// topicMatcher 维护一组订阅模式，用于 O(段数) 判定某个 topic 是否命中。
//
// 规则与 MQTT 类似但更严格：
//   - "a.b.c"   精确匹配；
//   - "a.*.c"   * 匹配恰好一个段；
//   - "a.#"     # 匹配剩余任意多段（含 0 段），且必须位于末尾；
//   - "#"       匹配全部；
//   - 不区分大小写。
type topicMatcher struct {
	patterns map[string][]string // 原始模式 -> 分段
}

func newTopicMatcher() *topicMatcher {
	return &topicMatcher{patterns: make(map[string][]string)}
}

// normalizeTopic 统一小写并去除首尾点。
func normalizeTopic(t string) string {
	t = strings.ToLower(strings.TrimSpace(t))
	return strings.Trim(t, ".")
}

// validPattern 校验订阅模式语法。
func validPattern(p string, maxLen int) error {
	p = normalizeTopic(p)
	if p == "" {
		return errors.New("模式不能为空")
	}
	if len(p) > maxLen {
		return fmt.Errorf("模式过长：%d > %d", len(p), maxLen)
	}
	segs := strings.Split(p, ".")
	for i, s := range segs {
		if s == "" {
			return fmt.Errorf("模式含空段：%q", p)
		}
		if s == "#" && i != len(segs)-1 {
			return fmt.Errorf("# 只能出现在末尾：%q", p)
		}
		if strings.ContainsAny(s, "#*") && s != "#" && s != "*" {
			return fmt.Errorf("通配符必须独占一个段：%q", p)
		}
	}
	return nil
}

// Add 注册一个订阅模式，返回是否是新增。
func (m *topicMatcher) Add(pattern string) (bool, error) {
	pattern = normalizeTopic(pattern)
	if err := validPattern(pattern, 256); err != nil {
		return false, err
	}
	m.patterns[pattern] = strings.Split(pattern, ".")
	return true, nil
}

// Remove 移除订阅模式，返回是否存在过。
func (m *topicMatcher) Remove(pattern string) bool {
	pattern = normalizeTopic(pattern)
	_, ok := m.patterns[pattern]
	delete(m.patterns, pattern)
	return ok
}

// Len 返回模式数量。
func (m *topicMatcher) Len() int { return len(m.patterns) }

// Match 判断 topic 是否命中任一模式，并返回命中的模式列表（去重、排序）。
func (m *topicMatcher) Match(topic string) []string {
	topic = normalizeTopic(topic)
	if topic == "" || len(m.patterns) == 0 {
		return nil
	}
	segs := strings.Split(topic, ".")
	var hits []string
	for pat, psegs := range m.patterns {
		if matchSegments(psegs, segs) {
			hits = append(hits, pat)
		}
	}
	sort.Strings(hits)
	return hits
}

// MatchAny 是 Match 的布尔快捷方式。
func (m *topicMatcher) MatchAny(topic string) bool {
	topic = normalizeTopic(topic)
	if topic == "" || len(m.patterns) == 0 {
		return false
	}
	segs := strings.Split(topic, ".")
	for _, psegs := range m.patterns {
		if matchSegments(psegs, segs) {
			return true
		}
	}
	return false
}

// Patterns 返回当前全部订阅模式（排序后）。
func (m *topicMatcher) Patterns() []string {
	out := make([]string, 0, len(m.patterns))
	for p := range m.patterns {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// matchSegments 是模式与 topic 分段的匹配核心。
func matchSegments(pattern, topic []string) bool {
	for i, p := range pattern {
		if p == "#" {
			return true
		}
		if i >= len(topic) {
			return false
		}
		if p == "*" {
			continue
		}
		if p != topic[i] {
			return false
		}
	}
	return len(pattern) == len(topic)
}

// ============================================================================
// 第 6 节：补发缓冲（按 seq 索引的环形缓冲 + ID 映射）
// ============================================================================

// replayEntry 是补发缓冲里的一条记录。
type replayEntry struct {
	seq   uint64
	id    string
	event Event
	at    time.Time
}

// replayBuffer 保存最近一段时间内的事件，供断线客户端按 lastSeq 补发。
//
// 设计要点：
//   - 定长环形数组，写入 O(1)，内存可控；
//   - 同时维护 id -> seq 的索引，支持 Last-Event-ID 续传；
//   - 过期由 TTL 与容量双重裁剪。
type replayBuffer struct {
	mu      sync.RWMutex
	ring    []replayEntry
	size    int
	head    int // 下一个写入位置
	count   int // 当前条数
	ttl     time.Duration
	minSeq  uint64 // 当前缓冲里最小 seq（为空时为 0）
	maxSeq  uint64
	idIndex map[string]uint64
	enabled bool
}

// newReplayBuffer 创建补发缓冲。size<=0 时关闭补发功能。
func newReplayBuffer(size int, ttl time.Duration) *replayBuffer {
	rb := &replayBuffer{
		size:    size,
		ttl:     ttl,
		idIndex: make(map[string]uint64),
		enabled: size > 0,
	}
	if size > 0 {
		rb.ring = make([]replayEntry, size)
	}
	return rb
}

// Append 写入一条事件并返回其 seq。
//
// 注意：调用者不应并发地自增 seq；网关里由 hub 串行分配。
func (rb *replayBuffer) Append(e Event) uint64 {
	if !rb.enabled {
		return e.Seq
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()

	entry := replayEntry{seq: e.Seq, id: e.ID, event: e.Clone(), at: time.Now()}
	rb.ring[rb.head] = entry
	rb.head = (rb.head + 1) % rb.size
	if rb.count < rb.size {
		rb.count++
	}
	if rb.minSeq == 0 || e.Seq < rb.minSeq {
		rb.minSeq = e.Seq
	}
	if e.Seq > rb.maxSeq {
		rb.maxSeq = e.Seq
	}
	if e.ID != "" {
		// 清理被覆盖条目的 ID 索引，避免 map 无限增长。
		if old := rb.ring[rb.head]; old.id != "" && old.seq != e.Seq {
			if cur, ok := rb.idIndex[old.id]; ok && cur == old.seq {
				delete(rb.idIndex, old.id)
			}
		}
		rb.idIndex[e.ID] = e.Seq
	}
	return e.Seq
}

// Since 返回 seq 大于 after 的全部事件，按 seq 升序。
func (rb *replayBuffer) Since(after uint64) []Event {
	if !rb.enabled {
		return nil
	}
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	if rb.count == 0 || after >= rb.maxSeq {
		return nil
	}
	out := make([]Event, 0, rb.count)
	start := (rb.head - rb.count + rb.size) % rb.size
	cutoff := time.Now().Add(-rb.ttl)
	for i := 0; i < rb.count; i++ {
		ent := rb.ring[(start+i)%rb.size]
		if ent.event.Topic == "" {
			continue
		}
		if ent.at.Before(cutoff) {
			continue
		}
		if ent.seq > after {
			out = append(out, ent.event.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// SeqOfID 通过事件 ID 反查 seq。
func (rb *replayBuffer) SeqOfID(id string) (uint64, bool) {
	if !rb.enabled || id == "" {
		return 0, false
	}
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	v, ok := rb.idIndex[id]
	return v, ok
}

// Bounds 返回缓冲里最小/最大 seq。缓冲为空时返回 (0, 已分配的最大 seq)。
func (rb *replayBuffer) Bounds() (min, max uint64) {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	if rb.count == 0 {
		return 0, rb.maxSeq
	}
	start := (rb.head - rb.count + rb.size) % rb.size
	return rb.ring[start].seq, rb.maxSeq
}

// Snapshot 返回当前缓冲内容的只读副本（调试用）。
func (rb *replayBuffer) Snapshot() []Event {
	if !rb.enabled {
		return nil
	}
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	out := make([]Event, 0, rb.count)
	start := (rb.head - rb.count + rb.size) % rb.size
	for i := 0; i < rb.count; i++ {
		ent := rb.ring[(start+i)%rb.size]
		if ent.event.Topic == "" {
			continue
		}
		out = append(out, ent.event.Clone())
	}
	return out
}

// Len 返回当前条数。
func (rb *replayBuffer) Len() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.count
}

// ============================================================================
// 第 7 节：WebSocket 帧层（RFC 6455 §5）
// ============================================================================

// CloseError 表示一次带关闭码的 WebSocket 关闭或协议错误。
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("websocket close %d: %s", e.Code, e.Reason)
}

// IsCloseError 判断 err 是否（可能被包装）为 *CloseError。
func IsCloseError(err error) (*CloseError, bool) {
	var ce *CloseError
	if errors.As(err, &ce) {
		return ce, true
	}
	return nil, false
}

// closeErr 构造一个 CloseError。
func closeErr(code int, format string, args ...any) *CloseError {
	return &CloseError{Code: code, Reason: fmt.Sprintf(format, args...)}
}

// closeCodeValid 判断关闭码是否允许出现在线上（RFC 6455 §7.4）。
func closeCodeValid(code int) bool {
	switch {
	case code >= 1000 && code <= 1003:
		return true
	case code >= 1007 && code <= 1014:
		return true
	case code >= 3000 && code <= 4999:
		return true
	default:
		return false
	}
}

// isControlOpcode 判断操作码是否为控制帧。
func isControlOpcode(op byte) bool { return op&0x8 != 0 }

// opcodeName 便于日志与错误信息。
func opcodeName(op byte) string {
	switch op {
	case opContinuation:
		return "continuation"
	case opText:
		return "text"
	case opBinary:
		return "binary"
	case opClose:
		return "close"
	case opPing:
		return "ping"
	case opPong:
		return "pong"
	default:
		return fmt.Sprintf("unknown(0x%x)", op)
	}
}

// frameHeader 是解析后的帧头。
type frameHeader struct {
	fin       bool
	rsv1      bool
	rsv2      bool
	rsv3      bool
	opcode    byte
	masked    bool
	maskKey   [4]byte
	length    int64
	headerLen int
}

// readFrameHeader 从 r 读取一个帧头。
//
// requireMask 为 true 时（服务端视角）强制要求客户端掩码；为 false 时
// （客户端视角）要求服务端不得掩码。maxPayload 用于在读取负载前就拒绝
// 超大帧，避免恶意长度导致内存暴涨。
func readFrameHeader(r *bufio.Reader, requireMask bool, maxPayload int64) (frameHeader, error) {
	var h frameHeader
	b0, err := r.ReadByte()
	if err != nil {
		return h, err
	}
	b1, err := r.ReadByte()
	if err != nil {
		return h, unexpectedEOF(err)
	}
	h.fin = b0&0x80 != 0
	h.rsv1 = b0&0x40 != 0
	h.rsv2 = b0&0x20 != 0
	h.rsv3 = b0&0x10 != 0
	h.opcode = b0 & 0x0F
	h.masked = b1&0x80 != 0
	length := int64(b1 & 0x7F)
	h.headerLen = 2

	if h.rsv1 || h.rsv2 || h.rsv3 {
		return h, closeErr(closeProtocolError, "RSV 位被置位但未协商任何扩展")
	}
	switch h.opcode {
	case opContinuation, opText, opBinary, opClose, opPing, opPong:
	default:
		return h, closeErr(closeProtocolError, "未知操作码 0x%x", h.opcode)
	}
	if requireMask && !h.masked {
		return h, closeErr(closeProtocolError, "客户端帧必须设置掩码")
	}
	if !requireMask && h.masked {
		return h, closeErr(closeProtocolError, "服务端帧不得设置掩码")
	}

	switch length {
	case 126:
		var buf [2]byte
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return h, unexpectedEOF(err)
		}
		length = int64(binary.BigEndian.Uint16(buf[:]))
		h.headerLen += 2
	case 127:
		var buf [8]byte
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return h, unexpectedEOF(err)
		}
		u := binary.BigEndian.Uint64(buf[:])
		if u > uint64(1)<<62 {
			return h, closeErr(closeProtocolError, "帧长度超出协议允许范围")
		}
		length = int64(u)
		h.headerLen += 8
	}
	if isControlOpcode(h.opcode) {
		if !h.fin {
			return h, closeErr(closeProtocolError, "控制帧不得分片")
		}
		if length > maxControlPayload {
			return h, closeErr(closeProtocolError, "控制帧负载超过 125 字节")
		}
	}
	if maxPayload > 0 && length > maxPayload {
		return h, closeErr(closeMessageTooBig, "帧负载 %d 超过上限 %d", length, maxPayload)
	}
	if length < 0 {
		return h, closeErr(closeProtocolError, "帧负载长度为负")
	}
	h.length = length
	if h.masked {
		if _, err := io.ReadFull(r, h.maskKey[:]); err != nil {
			return h, unexpectedEOF(err)
		}
		h.headerLen += 4
	}
	return h, nil
}

// unexpectedEOF 把 io 层错误规范化为协议错误。
func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &CloseError{Code: closeAbnormal, Reason: "连接在帧中途关闭"}
	}
	return err
}

// readFramePayload 读取并（如需要）反掩码负载。
func readFramePayload(r *bufio.Reader, h frameHeader) ([]byte, error) {
	if h.length == 0 {
		return nil, nil
	}
	buf := make([]byte, h.length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, unexpectedEOF(err)
	}
	if h.masked {
		maskBytes(buf, h.maskKey)
	}
	return buf, nil
}

// maskBytes 原地掩码 / 反掩码。掩码是对称操作。
func maskBytes(b []byte, key [4]byte) {
	for i := range b {
		b[i] ^= key[i&3]
	}
}

// randomBytes 返回 n 字节加密随机数；失败时退化到时间种子随机数。
func randomBytes(n int) []byte {
	buf := make([]byte, n)
	if _, err := crand.Read(buf); err == nil {
		return buf
	}
	// 极端情况下 crypto/rand 不可用（容器熵池耗尽），退化处理保证可用性。
	r := mathrand.New(mathrand.NewSource(time.Now().UnixNano()))
	for i := range buf {
		buf[i] = byte(r.Intn(256))
	}
	return buf
}

// computeAcceptKey 计算握手响应里的 Sec-WebSocket-Accept。
func computeAcceptKey(key string) string {
	h := sha1.New()
	io.WriteString(h, key)
	io.WriteString(h, websocketGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// frameWriter 串行化所有出站帧，保证不并发写同一个连接。
type frameWriter struct {
	mu      sync.Mutex
	w       *bufio.Writer
	conn    net.Conn
	timeout time.Duration
	mask    bool // 客户端写帧必须掩码
	metrics *metrics
	closed  atomic.Bool
}

// newFrameWriter 构造帧写入器。
func newFrameWriter(conn net.Conn, w *bufio.Writer, timeout time.Duration, mask bool, m *metrics) *frameWriter {
	if w == nil {
		w = bufio.NewWriterSize(conn, 16<<10)
	}
	return &frameWriter{w: w, conn: conn, timeout: timeout, mask: mask, metrics: m}
}

// writeFrame 写出一个帧。payload 会被原地掩码（调用方须确保独占所有权）。
func (fw *frameWriter) writeFrame(opcode byte, payload []byte, fin bool) error {
	if fw.closed.Load() {
		return errors.New("连接已关闭，无法写帧")
	}
	if isControlOpcode(opcode) && len(payload) > maxControlPayload {
		return fmt.Errorf("控制帧负载过大：%d", len(payload))
	}
	fw.mu.Lock()
	defer fw.mu.Unlock()

	if fw.timeout > 0 && fw.conn != nil {
		_ = fw.conn.SetWriteDeadline(time.Now().Add(fw.timeout))
	}

	var head [14]byte
	head[0] = opcode
	if fin {
		head[0] |= 0x80
	}
	n := 2
	var maskKey [4]byte
	if fw.mask {
		head[1] = 0x80
		copy(maskKey[:], randomBytes(4))
	}
	l := len(payload)
	switch {
	case l < 126:
		head[1] |= byte(l)
	case l <= 0xFFFF:
		head[1] |= 126
		binary.BigEndian.PutUint16(head[n:], uint16(l))
		n += 2
	default:
		head[1] |= 127
		binary.BigEndian.PutUint64(head[n:], uint64(l))
		n += 8
	}
	if fw.mask {
		copy(head[n:], maskKey[:])
		n += 4
		// 掩码会原地改写负载，因此必须先复制，避免污染调用方缓冲区
		// （分片写同一个大 buffer 时尤其致命）。
		masked := make([]byte, len(payload))
		copy(masked, payload)
		maskBytes(masked, maskKey)
		payload = masked
	}
	if _, err := fw.w.Write(head[:n]); err != nil {
		return err
	}
	if l > 0 {
		if _, err := fw.w.Write(payload); err != nil {
			return err
		}
	}
	if err := fw.w.Flush(); err != nil {
		return err
	}
	if fw.metrics != nil {
		fw.metrics.framesOut.Add(1)
		fw.metrics.bytesOut.Add(int64(n + l))
	}
	return nil
}

// writeMessage 写一条消息，超过 maxFramePayload 时按 32 KiB 分片。
func (fw *frameWriter) writeMessage(opcode byte, data []byte, maxFrame int) error {
	const fragSize = 32 << 10
	if maxFrame <= 0 || len(data) <= maxFrame {
		return fw.writeFrame(opcode, data, true)
	}
	first := true
	for off := 0; off < len(data); {
		end := off + fragSize
		if end > len(data) {
			end = len(data)
		}
		chunk := data[off:end]
		op := opcode
		if !first {
			op = opContinuation
		}
		if err := fw.writeFrame(op, chunk, end == len(data)); err != nil {
			return err
		}
		first = false
		off = end
	}
	return nil
}

// writeText 写文本帧。
func (fw *frameWriter) writeText(b []byte, maxFrame int) error {
	return fw.writeMessage(opText, b, maxFrame)
}

// writeBinary 写二进制帧。
func (fw *frameWriter) writeBinary(b []byte, maxFrame int) error {
	return fw.writeMessage(opBinary, b, maxFrame)
}

// writeClose 发送关闭帧。code 为 0 表示不带负载。
func (fw *frameWriter) writeClose(code int, reason string) error {
	if code == 0 || !closeCodeValid(code) {
		return fw.writeFrame(opClose, nil, true)
	}
	rb := []byte(reason)
	if len(rb) > maxControlPayload-2 {
		rb = rb[:maxControlPayload-2]
	}
	buf := make([]byte, 2+len(rb))
	binary.BigEndian.PutUint16(buf[:2], uint16(code))
	copy(buf[2:], rb)
	// UTF-8 截断可能切在码点中间，退化为只有关闭码。
	if !validUTF8Prefix(buf[2:]) {
		buf = buf[:2]
	}
	return fw.writeFrame(opClose, buf, true)
}

// writePing 发送 ping。
func (fw *frameWriter) writePing(payload []byte) error {
	if len(payload) > maxControlPayload {
		payload = payload[:maxControlPayload]
	}
	return fw.writeFrame(opPing, payload, true)
}

// writePong 发送 pong。
func (fw *frameWriter) writePong(payload []byte) error {
	if len(payload) > maxControlPayload {
		payload = payload[:maxControlPayload]
	}
	return fw.writeFrame(opPong, payload, true)
}

// Close 标记写入器关闭并尽量刷出缓冲。
func (fw *frameWriter) Close() error {
	fw.closed.Store(true)
	fw.mu.Lock()
	defer fw.mu.Unlock()
	return fw.w.Flush()
}

// validUTF8Prefix 判断 b 是否是合法 UTF-8；若末尾截断则返回 false。
func validUTF8Prefix(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	for len(b) > 0 {
		r, size := decodeRune(b)
		if r == 0xFFFD && size == 1 {
			return false
		}
		b = b[size:]
	}
	return true
}

// decodeRune 是 utf8.DecodeRune 的内联替代，避免额外导入。
func decodeRune(b []byte) (rune, int) {
	if len(b) == 0 {
		return 0, 0
	}
	c := b[0]
	if c < 0x80 {
		return rune(c), 1
	}
	n := 0
	switch {
	case c&0xE0 == 0xC0:
		n = 2
	case c&0xF0 == 0xE0:
		n = 3
	case c&0xF8 == 0xF0:
		n = 4
	default:
		return 0xFFFD, 1
	}
	if len(b) < n {
		return 0xFFFD, 1
	}
	var r rune
	switch n {
	case 2:
		r = rune(c&0x1F)<<6 | rune(b[1]&0x3F)
	case 3:
		r = rune(c&0x0F)<<12 | rune(b[1]&0x3F)<<6 | rune(b[2]&0x3F)
	case 4:
		r = rune(c&0x07)<<18 | rune(b[1]&0x3F)<<12 | rune(b[2]&0x3F)<<6 | rune(b[3]&0x3F)
	}
	return r, n
}

// ============================================================================
// 第 8 节：连接对象（消息重组 + 控制帧内联处理）
// ============================================================================

// wsConn 封装一条已完成握手的连接。
type wsConn struct {
	conn     net.Conn
	br       *bufio.Reader
	fw       *frameWriter
	maxFrame int64
	maxMsg   int64
	metrics  *metrics
	// requireMask 表示本端期望收到「带掩码」的帧：
	// 服务端视角为 true（客户端必须掩码），客户端视角为 false。
	requireMask bool

	// 读循环状态
	lastPong atomic.Int64 // UnixNano

	// onClose 在检测到关闭帧时被调用一次（用于指标统计）。
	closeOnce sync.Once
}

// newWSConn 构造连接对象。
func newWSConn(conn net.Conn, br *bufio.Reader, fw *frameWriter, maxFrame, maxMsg int64, m *metrics) *wsConn {
	if br == nil {
		br = bufio.NewReaderSize(conn, 16<<10)
	}
	c := &wsConn{conn: conn, br: br, fw: fw, maxFrame: maxFrame, maxMsg: maxMsg, metrics: m, requireMask: true}
	c.lastPong.Store(time.Now().UnixNano())
	return c
}

// markClientClose 记录一次客户端主动关闭。
func (c *wsConn) markClientClose() {
	c.closeOnce.Do(func() {
		if c.metrics != nil {
			c.metrics.closedByClient.Add(1)
		}
	})
}

// ReadMessage 读取一条完整消息（自动处理分片与 ping/pong）。
//
// 返回的 payload 由调用方独占；关闭帧会返回 *CloseError。
func (c *wsConn) ReadMessage() (byte, []byte, error) {
	var (
		msgOpcode byte
		frag      bytes.Buffer
		inFrag    bool
		total     int64
	)
	for {
		h, err := readFrameHeader(c.br, c.requireMask, c.maxFrame)
		if err != nil {
			return 0, nil, err
		}
		if c.metrics != nil {
			c.metrics.framesIn.Add(1)
			c.metrics.bytesIn.Add(int64(h.headerLen) + h.length)
		}
		payload, err := readFramePayload(c.br, h)
		if err != nil {
			return 0, nil, err
		}

		switch h.opcode {
		case opPing:
			if err := c.fw.writePong(payload); err != nil {
				return 0, nil, err
			}
			continue
		case opPong:
			c.lastPong.Store(time.Now().UnixNano())
			if c.metrics != nil {
				c.metrics.pongRecv.Add(1)
			}
			continue
		case opClose:
			code := closeNoStatus
			reason := ""
			if len(payload) >= 2 {
				code = int(binary.BigEndian.Uint16(payload[:2]))
				if !closeCodeValid(code) {
					code = closeProtocolError
					reason = "非法的关闭码"
				} else {
					reason = string(payload[2:])
					if !validUTF8Prefix(payload[2:]) {
						code = closeInvalidPayload
						reason = "关闭原因不是合法 UTF-8"
					}
				}
			} else if len(payload) == 1 {
				code = closeProtocolError
				reason = "关闭帧负载长度非法"
			}
			c.markClientClose()
			_ = c.fw.writeClose(closeNormal, "")
			return 0, nil, &CloseError{Code: code, Reason: reason}
		case opText, opBinary:
			if inFrag {
				return 0, nil, closeErr(closeProtocolError, "分片未结束就收到新的数据帧")
			}
			if h.fin {
				if c.metrics != nil {
					c.metrics.messagesIn.Add(1)
				}
				return h.opcode, payload, nil
			}
			msgOpcode = h.opcode
			inFrag = true
			total = int64(len(payload))
			frag.Write(payload)
			continue
		case opContinuation:
			if !inFrag {
				return 0, nil, closeErr(closeProtocolError, "收到无起始帧的 continuation")
			}
			total += int64(len(payload))
			if total > c.maxMsg {
				return 0, nil, closeErr(closeMessageTooBig, "消息总长 %d 超过上限 %d", total, c.maxMsg)
			}
			frag.Write(payload)
			if h.fin {
				if c.metrics != nil {
					c.metrics.messagesIn.Add(1)
				}
				return msgOpcode, frag.Bytes(), nil
			}
			continue
		}
	}
}

// LastPong 返回最近一次 pong 的时间。
func (c *wsConn) LastPong() time.Time {
	return time.Unix(0, c.lastPong.Load())
}

// Close 关闭底层连接。
func (c *wsConn) Close() error {
	_ = c.fw.Close()
	return c.conn.Close()
}

// ============================================================================
// 第 9 节：握手（服务端 upgrade / 客户端 dial）
// ============================================================================

// handshakeInfo 记录一次成功握手的元信息。
type handshakeInfo struct {
	RemoteAddr string
	Origin     string
	UserAgent  string
	Protocol   string
	Key        string
}

// supportedSubprotocols 是网关愿意接受的子协议，按优先级排序。
var supportedSubprotocols = []string{"gateway.v1", "wsgateway.demo"}

// selectSubprotocol 从客户端提供的列表里挑一个服务端支持的。
func selectSubprotocol(header string) string {
	if header == "" {
		return ""
	}
	offered := strings.Split(header, ",")
	for _, want := range supportedSubprotocols {
		for _, got := range offered {
			if strings.EqualFold(strings.TrimSpace(got), want) {
				return want
			}
		}
	}
	return ""
}

// authorizeRequest 校验下游是否携带了合法的访问令牌。
//
// 支持三种携带方式，按优先级依次检查：
//  1. Authorization: Bearer <token>
//  2. X-Auth-Token: <token>
//  3. ?token=<token>（给无法自定义请求头的浏览器客户端用）
//
// 未配置令牌时一律放行；比较使用常量时间实现，避免时序侧信道。
func authorizeRequest(r *http.Request, tokens []string) bool {
	if len(tokens) == 0 {
		return true
	}
	var supplied []string
	if h := strings.TrimSpace(r.Header.Get("Authorization")); h != "" {
		if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
			supplied = append(supplied, strings.TrimSpace(h[7:]))
		}
	}
	if v := strings.TrimSpace(r.Header.Get("X-Auth-Token")); v != "" {
		supplied = append(supplied, v)
	}
	if v := strings.TrimSpace(r.URL.Query().Get("token")); v != "" {
		supplied = append(supplied, v)
	}
	for _, got := range supplied {
		for _, want := range tokens {
			if subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1 {
				return true
			}
		}
	}
	return false
}

// msgLimiter 是每会话独立的上行令牌桶，防止客户端用控制消息打爆网关。
type msgLimiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newMsgLimiter(perSecond int) *msgLimiter {
	if perSecond <= 0 {
		perSecond = 200
	}
	burst := float64(perSecond * 2)
	return &msgLimiter{
		rate:   float64(perSecond),
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

// Allow 判断当前消息是否放行。
func (l *msgLimiter) Allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(l.last).Seconds()
	l.last = now
	l.tokens += elapsed * l.rate
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}

// originAllowed 判断 Origin 是否在允许列表内。
//
// 允许列表为空表示不校验（本地开发默认），"*" 表示通配。
func originAllowed(origin string, allowed []string) bool {
	if len(allowed) == 0 || origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	host := origin
	if err == nil && u.Host != "" {
		host = u.Host
	}
	for _, a := range allowed {
		a = strings.TrimSpace(a)
		if a == "*" {
			return true
		}
		if strings.EqualFold(a, origin) || strings.EqualFold(a, host) {
			return true
		}
	}
	return false
}

// isWebSocketUpgrade 判断请求是否是 WebSocket 升级请求。
func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, v := range r.Header.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				return true
			}
		}
	}
	return false
}

// upgradeWebSocket 执行服务端握手并接管连接。
func upgradeWebSocket(w http.ResponseWriter, r *http.Request, cfg *Config, m *metrics) (*wsConn, *handshakeInfo, error) {
	info := &handshakeInfo{
		RemoteAddr: r.RemoteAddr,
		Origin:     r.Header.Get("Origin"),
		UserAgent:  r.UserAgent(),
	}
	fail := func(code int, format string, args ...any) (*wsConn, *handshakeInfo, error) {
		if m != nil {
			m.handshakeFail.Add(1)
		}
		http.Error(w, fmt.Sprintf(format, args...), code)
		return nil, nil, fmt.Errorf("握手失败：%s", fmt.Sprintf(format, args...))
	}

	if r.Method != http.MethodGet {
		return fail(http.StatusMethodNotAllowed, "WebSocket 握手必须使用 GET")
	}
	if !isWebSocketUpgrade(r) {
		return fail(http.StatusBadRequest, "缺少 Upgrade: websocket")
	}
	if v := r.Header.Get("Sec-WebSocket-Version"); v != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		return fail(http.StatusUpgradeRequired, "不支持的 WebSocket 版本：%q", v)
	}
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		return fail(http.StatusBadRequest, "缺少 Sec-WebSocket-Key")
	}
	if raw, err := base64.StdEncoding.DecodeString(key); err != nil || len(raw) != 16 {
		return fail(http.StatusBadRequest, "Sec-WebSocket-Key 非法")
	}
	if !originAllowed(info.Origin, cfg.AllowedOrigins) {
		return fail(http.StatusForbidden, "Origin 不被允许：%q", info.Origin)
	}
	info.Protocol = selectSubprotocol(r.Header.Get("Sec-WebSocket-Protocol"))
	info.Key = key

	hj, ok := w.(http.Hijacker)
	if !ok {
		return fail(http.StatusInternalServerError, "当前 ResponseWriter 不支持 Hijack")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return fail(http.StatusInternalServerError, "Hijack 失败：%v", err)
	}
	// 握手成功后不再受 http.Server 的超时控制，需要自行设置截止时间。
	_ = conn.SetDeadline(time.Now().Add(cfg.HandshakeTimeout))

	var resp bytes.Buffer
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	resp.WriteString("Sec-WebSocket-Accept: " + computeAcceptKey(key) + "\r\n")
	if info.Protocol != "" {
		resp.WriteString("Sec-WebSocket-Protocol: " + info.Protocol + "\r\n")
	}
	resp.WriteString("Server: " + programName + "/" + programVersion + "\r\n")
	resp.WriteString("\r\n")
	if _, err := conn.Write(resp.Bytes()); err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("写握手响应失败：%w", err)
	}
	_ = conn.SetDeadline(time.Time{})

	fw := newFrameWriter(conn, rw.Writer, cfg.WriteTimeout, false, m)
	ws := newWSConn(conn, rw.Reader, fw, cfg.MaxFramePayload, cfg.MaxMessageSize, m)
	if m != nil {
		m.handshakeOK.Add(1)
	}
	return ws, info, nil
}

// dialWebSocket 作为客户端发起握手，用于自检与上游 WebSocket 桥接。
func dialWebSocket(ctx context.Context, rawURL string, header http.Header, timeout time.Duration) (*wsConn, *http.Response, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, err
	}
	switch u.Scheme {
	case "ws", "http":
		u.Scheme = "http"
	case "wss", "https":
		u.Scheme = "https"
	default:
		return nil, nil, fmt.Errorf("不支持的 scheme：%q", u.Scheme)
	}
	host := u.Host
	if u.Port() == "" {
		if u.Scheme == "https" {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, nil, err
	}
	key := base64.StdEncoding.EncodeToString(randomBytes(16))
	var req bytes.Buffer
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\n", u.RequestURI())
	fmt.Fprintf(&req, "Host: %s\r\n", u.Host)
	req.WriteString("Upgrade: websocket\r\n")
	req.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&req, "Sec-WebSocket-Key: %s\r\n", key)
	req.WriteString("Sec-WebSocket-Version: 13\r\n")
	req.WriteString("User-Agent: " + programName + "/" + programVersion + "\r\n")
	for k, vs := range header {
		for _, v := range vs {
			fmt.Fprintf(&req, "%s: %s\r\n", k, v)
		}
	}
	req.WriteString("\r\n")
	if timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}
	if _, err := conn.Write(req.Bytes()); err != nil {
		conn.Close()
		return nil, nil, err
	}
	br := bufio.NewReaderSize(conn, 16<<10)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("读取握手响应失败：%w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		conn.Close()
		return nil, resp, fmt.Errorf("握手被拒绝：%d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if got, want := resp.Header.Get("Sec-WebSocket-Accept"), computeAcceptKey(key); got != want {
		conn.Close()
		return nil, resp, fmt.Errorf("Sec-WebSocket-Accept 不匹配：got=%q want=%q", got, want)
	}
	_ = conn.SetDeadline(time.Time{})
	fw := newFrameWriter(conn, nil, timeout, true, nil)
	ws := newWSConn(conn, br, fw, defaultMaxFramePayload, defaultMaxMessageSize, nil)
	ws.requireMask = false // 客户端收到的是服务端帧，不带掩码
	return ws, resp, nil
}

// ============================================================================
// 第 10 节：SSE 解析器（WHATWG EventSource 的一个严格子集）
// ============================================================================

// sseEvent 是一次 SSE 分发（空行分隔）产生的事件。
type sseEvent struct {
	ID    string
	Type  string
	Data  string
	Retry time.Duration
}

// sseParser 逐行解析 text/event-stream。
//
// 规范要点（这里只实现网关需要的部分）：
//   - 行分隔符为 CRLF、LF 或 CR；
//   - ":" 开头为注释行，忽略；
//   - "data:" 后可有单个空格，多个 data 行用 \n 拼接；
//   - 空行触发分发；只有 data 字段非空才算一次事件；
//   - 字段名未知时忽略（向前兼容）。
type sseParser struct {
	br       *bufio.Reader
	maxBytes int64
	// 跨事件保留的状态
	lastID  string
	retry   time.Duration
	lineNo  int
	started bool
}

func newSSEParser(r io.Reader) *sseParser {
	return &sseParser{
		br:       bufio.NewReaderSize(r, 32<<10),
		maxBytes: 4 << 20,
		retry:    3 * time.Second,
	}
}

// readLine 读取一行（不含行尾），兼容 CRLF / LF / 单独 CR。
func (p *sseParser) readLine() (string, error) {
	var buf bytes.Buffer
	for {
		b, err := p.br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) && buf.Len() > 0 {
				return buf.String(), nil
			}
			return buf.String(), err
		}
		if b == '\n' {
			s := buf.String()
			p.lineNo++
			return strings.TrimSuffix(s, "\r"), nil
		}
		if b == '\r' {
			// 尝试吞掉紧随其后的 \n。
			if next, err := p.br.Peek(1); err == nil && next[0] == '\n' {
				_, _ = p.br.Discard(1)
			}
			s := buf.String()
			p.lineNo++
			return s, nil
		}
		buf.WriteByte(b)
		if int64(buf.Len()) > p.maxBytes {
			return "", fmt.Errorf("SSE 单行超过上限 %d 字节（第 %d 行）", p.maxBytes, p.lineNo+1)
		}
	}
}

// Next 返回下一个事件；流结束返回 io.EOF。
func (p *sseParser) Next() (*sseEvent, error) {
	var (
		data    strings.Builder
		event   string
		id      string
		hasData bool
	)
	for {
		line, err := p.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				if hasData {
					ev := p.build(data.String(), event, id)
					return ev, nil
				}
				return nil, io.EOF
			}
			return nil, err
		}
		if !p.started {
			p.started = true
			// 去掉可能的 UTF-8 BOM。
			line = strings.TrimPrefix(line, "\ufeff")
		}
		if line == "" {
			if !hasData {
				// 空事件只重置事件级字段。
				event = ""
				id = ""
				continue
			}
			return p.build(data.String(), event, id), nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value := line, ""
		if i := strings.IndexByte(line, ':'); i >= 0 {
			field, value = line[:i], line[i+1:]
			value = strings.TrimPrefix(value, " ")
		}
		switch field {
		case "data":
			if hasData {
				data.WriteByte('\n')
			}
			data.WriteString(value)
			hasData = true
		case "event":
			event = value
		case "id":
			if !strings.ContainsRune(value, 0) {
				id = value
			}
		case "retry":
			if n, err := strconv.Atoi(value); err == nil && n >= 0 {
				p.retry = time.Duration(n) * time.Millisecond
			}
		default:
			// 未知字段按规范忽略。
		}
	}
}

// build 组合事件并更新跨事件状态（lastID / retry）。
//
// 按规范，id 字段会跨事件保留：没有 id 的事件沿用上一条的 Last-Event-ID，
// 这样断线重连时客户端就能带回去继续续传。
func (p *sseParser) build(data, event, id string) *sseEvent {
	if id != "" {
		p.lastID = id
	}
	effective := id
	if effective == "" {
		effective = p.lastID
	}
	return &sseEvent{ID: effective, Type: event, Data: data, Retry: p.retry}
}

// ============================================================================
// 第 11 节：指数退避
// ============================================================================

// backoff 计算带抖动的指数退避。
type backoff struct {
	min  time.Duration
	max  time.Duration
	cur  time.Duration
	rand *mathrand.Rand
	mu   sync.Mutex
}

func newBackoff(min, max time.Duration) *backoff {
	if min <= 0 {
		min = defaultBackoffMin
	}
	if max < min {
		max = min
	}
	return &backoff{
		min:  min,
		max:  max,
		cur:  min,
		rand: mathrand.New(mathrand.NewSource(time.Now().UnixNano())),
	}
}

// Next 返回下一次退避时长，并推进状态。
//
// 抖动采用「±25%」的均匀分布，避免大量客户端在同一时刻重连造成雪崩。
func (b *backoff) Next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.cur
	jitter := time.Duration(float64(d) * (0.75 + b.rand.Float64()*0.5))
	b.cur *= 2
	if b.cur > b.max {
		b.cur = b.max
	}
	return jitter
}

// Reset 在成功建连后调用。
func (b *backoff) Reset() {
	b.mu.Lock()
	b.cur = b.min
	b.mu.Unlock()
}

// ============================================================================
// 第 12 节：上游健康状态
// ============================================================================

// upstreamHealth 记录单个上游的运行状态，供 /healthz 与调试接口使用。
type upstreamHealth struct {
	mu          sync.RWMutex
	name        string
	kind        UpstreamKind
	state       string // "starting" | "connected" | "backoff" | "stopped"
	lastError   string
	lastEventAt time.Time
	connectedAt time.Time
	events      uint64
	errors      uint64
	reconnects  uint64
	lastCursor  string
}

// snapshot 是 upstreamHealth 的只读快照。
type upstreamHealthSnapshot struct {
	Name        string       `json:"name"`
	Kind        UpstreamKind `json:"kind"`
	State       string       `json:"state"`
	LastError   string       `json:"lastError,omitempty"`
	LastEventAt string       `json:"lastEventAt,omitempty"`
	ConnectedAt string       `json:"connectedAt,omitempty"`
	Events      uint64       `json:"events"`
	Errors      uint64       `json:"errors"`
	Reconnects  uint64       `json:"reconnects"`
	LastCursor  string       `json:"lastCursor,omitempty"`
}

func (h *upstreamHealth) snapshot() upstreamHealthSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s := upstreamHealthSnapshot{
		Name:       h.name,
		Kind:       h.kind,
		State:      h.state,
		LastError:  h.lastError,
		Events:     h.events,
		Errors:     h.errors,
		Reconnects: h.reconnects,
		LastCursor: h.lastCursor,
	}
	if !h.lastEventAt.IsZero() {
		s.LastEventAt = h.lastEventAt.Format(time.RFC3339Nano)
	}
	if !h.connectedAt.IsZero() {
		s.ConnectedAt = h.connectedAt.Format(time.RFC3339Nano)
	}
	return s
}

func (h *upstreamHealth) setState(state string) {
	h.mu.Lock()
	h.state = state
	h.mu.Unlock()
}

func (h *upstreamHealth) onConnect() {
	h.mu.Lock()
	h.state = "connected"
	h.connectedAt = time.Now()
	h.lastError = ""
	h.mu.Unlock()
}

func (h *upstreamHealth) onError(err error, reconnecting bool) {
	h.mu.Lock()
	h.errors++
	h.lastError = err.Error()
	if reconnecting {
		h.reconnects++
		h.state = "backoff"
	}
	h.mu.Unlock()
}

func (h *upstreamHealth) onEvent(id string) {
	h.mu.Lock()
	h.events++
	h.lastEventAt = time.Now()
	if id != "" {
		h.lastCursor = id
	}
	h.mu.Unlock()
}

// ============================================================================
// 第 13 节：上游适配器 —— SSE
// ============================================================================

// sseUpstream 以 EventSource 语义持续订阅上游。
type sseUpstream struct {
	spec   UpstreamSpec
	cfg    *Config
	log    *slog.Logger
	m      *metrics
	client *http.Client
	health *upstreamHealth

	lastEventID string
	retryHint   time.Duration
}

func newSSEUpstream(spec UpstreamSpec, cfg *Config, log *slog.Logger, m *metrics) *sseUpstream {
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          16,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    false,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	return &sseUpstream{
		spec:   spec,
		cfg:    cfg,
		log:    log,
		m:      m,
		client: &http.Client{Transport: tr}, // 不设 Timeout：SSE 是长连接
		health: &upstreamHealth{name: spec.Name, kind: UpstreamSSE, state: "starting"},
	}
}

// Run 阻塞运行直到 ctx 取消，内部负责重连。
func (s *sseUpstream) Run(ctx context.Context, sink func(Event)) error {
	bo := newBackoff(s.cfg.BackoffMin, s.cfg.BackoffMax)
	for {
		if ctx.Err() != nil {
			s.health.setState("stopped")
			return ctx.Err()
		}
		err := s.connectOnce(ctx, sink)
		if ctx.Err() != nil {
			s.health.setState("stopped")
			return ctx.Err()
		}
		if err == nil {
			// 上游正常结束（EOF），快速重连。
			err = io.EOF
		}
		s.health.onError(err, true)
		s.m.upstreamErrors.Add(1)
		s.m.upstreamReconnects.Add(1)
		s.log.Warn("SSE 上游断开，准备重连", "err", err, "lastEventID", s.lastEventID)
		wait := bo.Next()
		if s.retryHint > 0 && s.retryHint < wait {
			wait = s.retryHint
		}
		select {
		case <-ctx.Done():
			s.health.setState("stopped")
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// connectOnce 建立一次 SSE 连接并消费到断开为止。
func (s *sseUpstream) connectOnce(ctx context.Context, sink func(Event)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.spec.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("User-Agent", programName+"/"+programVersion)
	for k, v := range s.spec.Headers {
		req.Header.Set(k, v)
	}
	if s.lastEventID != "" {
		req.Header.Set("Last-Event-ID", s.lastEventID)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("SSE 请求失败：%w", err)
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("SSE 状态码 %d：%s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(strings.ToLower(ct), "text/event-stream") {
		return fmt.Errorf("SSE Content-Type 非法：%q", ct)
	}
	s.health.onConnect()
	s.log.Info("SSE 上游已连接", "url", s.spec.URL)

	p := newSSEParser(resp.Body)
	if s.retryHint > 0 {
		p.retry = s.retryHint
	}
	for {
		ev, err := p.Next()
		if err != nil {
			s.retryHint = p.retry
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if ev.ID != "" {
			s.lastEventID = ev.ID
		}
		if ev.Retry > 0 {
			s.retryHint = ev.Retry
		}
		if ev.Data == "" {
			continue
		}
		out, ok := s.mapEvent(ev)
		if !ok {
			continue
		}
		s.health.onEvent(ev.ID)
		s.m.upstreamEvents.Add(1)
		sink(out)
	}
}

// mapEvent 把 SSE 事件映射为统一信封。
func (s *sseUpstream) mapEvent(ev *sseEvent) (Event, bool) {
	topic := s.spec.Topic
	typ := ev.Type
	data := json.RawMessage(strings.TrimSpace(ev.Data))

	// 支持上游直接发 JSON 信封：{"topic":..,"type":..,"data":..}
	if len(data) > 0 && data[0] == '{' {
		var env struct {
			Topic string          `json:"topic"`
			Type  string          `json:"type"`
			ID    string          `json:"id"`
			Data  json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(data, &env); err == nil && env.Topic != "" && len(env.Data) > 0 {
			if topic == "" {
				topic = env.Topic
			}
			if env.Type != "" {
				typ = env.Type
			}
			if ev.ID == "" && env.ID != "" {
				ev.ID = env.ID
			}
			data = env.Data
		}
	}
	if topic == "" {
		topic = "sse." + s.spec.Name
	}
	topic = joinTopic(s.spec.TopicPrefix, topic)
	if typ == "" {
		typ = "event"
	}
	if !json.Valid(data) {
		// 非 JSON 的纯文本负载包装成 {"text": "..."}。
		quoted, _ := json.Marshal(string(data))
		data = json.RawMessage(`{"text":` + string(quoted) + `}`)
	}
	return Event{
		ID:     ev.ID,
		Topic:  topic,
		Type:   typ,
		Source: s.spec.Name,
		Time:   time.Now(),
		Data:   data,
		Meta: map[string]string{
			"transport": "sse",
			"upstream":  s.spec.Name,
		},
	}, true
}

// joinTopic 拼接前缀与 topic，自动规整分隔符。
func joinTopic(prefix, topic string) string {
	prefix = strings.Trim(prefix, ".")
	topic = strings.Trim(topic, ".")
	switch {
	case prefix == "":
		return normalizeTopic(topic)
	case topic == "":
		return normalizeTopic(prefix)
	default:
		return normalizeTopic(prefix + "." + topic)
	}
}

// ============================================================================
// 第 14 节：上游适配器 —— HTTP 长轮询
// ============================================================================

// longPollUpstream 以「带游标的反复 GET」方式拉取上游。
type longPollUpstream struct {
	spec   UpstreamSpec
	cfg    *Config
	log    *slog.Logger
	m      *metrics
	client *http.Client
	health *upstreamHealth

	cursor string
	// errStreak 用于在连续失败时放大等待时间。
	errStreak int
}

func newLongPollUpstream(spec UpstreamSpec, cfg *Config, log *slog.Logger, m *metrics) *longPollUpstream {
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
	}
	timeout := 60 * time.Second
	return &longPollUpstream{
		spec:   spec,
		cfg:    cfg,
		log:    log,
		m:      m,
		client: &http.Client{Transport: tr, Timeout: timeout},
		health: &upstreamHealth{name: spec.Name, kind: UpstreamLongPoll, state: "starting"},
	}
}

// Run 阻塞运行直到 ctx 取消。
func (lp *longPollUpstream) Run(ctx context.Context, sink func(Event)) error {
	bo := newBackoff(lp.cfg.BackoffMin, lp.cfg.BackoffMax)
	interval := lp.spec.PollInterval
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	lp.health.setState("starting")
	for {
		if ctx.Err() != nil {
			lp.health.setState("stopped")
			return ctx.Err()
		}
		got, empty, err := lp.pollOnce(ctx, sink)
		if ctx.Err() != nil {
			lp.health.setState("stopped")
			return ctx.Err()
		}
		if err != nil {
			lp.errStreak++
			lp.health.onError(err, true)
			lp.m.upstreamErrors.Add(1)
			lp.m.upstreamReconnects.Add(1)
			lp.log.Warn("长轮询失败", "err", err, "streak", lp.errStreak, "cursor", lp.cursor)
			wait := bo.Next()
			select {
			case <-ctx.Done():
				lp.health.setState("stopped")
				return ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		lp.errStreak = 0
		bo.Reset()
		lp.health.onConnect()
		switch {
		case got > 0:
			// 有数据则立即继续拉取，尽快追平积压。
			continue
		case empty:
			// 上游明确表示「没有新数据」，退避到正常间隔。
			select {
			case <-ctx.Done():
				lp.health.setState("stopped")
				return ctx.Err()
			case <-time.After(interval):
			}
		default:
			select {
			case <-ctx.Done():
				lp.health.setState("stopped")
				return ctx.Err()
			case <-time.After(interval / 2):
			}
		}
	}
}

// longPollItem 是长轮询响应里的单条事件。
type longPollItem struct {
	ID    string            `json:"id"`
	Seq   uint64            `json:"seq"`
	Topic string            `json:"topic"`
	Type  string            `json:"type"`
	Time  string            `json:"time"`
	Data  json.RawMessage   `json:"data"`
	Meta  map[string]string `json:"meta"`
}

// pollOnce 发起一次长轮询请求，返回投递条数与「是否空轮询」。
func (lp *longPollUpstream) pollOnce(ctx context.Context, sink func(Event)) (int, bool, error) {
	u, err := url.Parse(lp.spec.URL)
	if err != nil {
		return 0, false, err
	}
	q := u.Query()
	cursorParam := lp.spec.CursorParam
	if cursorParam == "" {
		cursorParam = "cursor"
	}
	if lp.cursor != "" {
		q.Set(cursorParam, lp.cursor)
	}
	maxBatch := lp.spec.MaxBatch
	if maxBatch <= 0 {
		maxBatch = 100
	}
	q.Set("limit", strconv.Itoa(maxBatch))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, false, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", programName+"/"+programVersion)
	for k, v := range lp.spec.Headers {
		req.Header.Set(k, v)
	}
	resp, err := lp.client.Do(req)
	if err != nil {
		return 0, false, fmt.Errorf("长轮询请求失败：%w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return 0, false, fmt.Errorf("读取长轮询响应失败：%w", err)
	}
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotModified {
		return 0, true, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 0, false, fmt.Errorf("长轮询状态码 %d：%s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return 0, true, nil
	}

	// 响应可以是「信封对象」（带 items / cursor 字段），也可以直接是数组。
	itemsField := defaultString(lp.spec.ItemsField, "items")
	cursorField := defaultString(lp.spec.CursorField, "cursor")
	trimmed := bytes.TrimSpace(body)
	var (
		itemsRaw  json.RawMessage
		cursorRaw json.RawMessage
	)
	switch {
	case len(trimmed) > 0 && trimmed[0] == '[':
		itemsRaw = trimmed
	case len(trimmed) > 0 && trimmed[0] == '{':
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			return 0, false, fmt.Errorf("解析长轮询响应失败：%w", err)
		}
		itemsRaw = envelope[itemsField]
		cursorRaw = envelope[cursorField]
		if len(cursorRaw) == 0 {
			cursorRaw = envelope["cursor"]
		}
	default:
		return 0, false, errors.New("长轮询响应既不是 JSON 对象也不是数组")
	}

	var items []json.RawMessage
	if len(itemsRaw) > 0 {
		if err := json.Unmarshal(itemsRaw, &items); err != nil {
			return 0, false, fmt.Errorf("解析长轮询 items 字段失败：%w", err)
		}
	}

	n := 0
	for _, rawItem := range items {
		item, ok := lp.parseItem(rawItem)
		if !ok {
			continue
		}
		ev := lp.mapItem(item)
		lp.health.onEvent(item.ID)
		lp.m.upstreamEvents.Add(1)
		sink(ev)
		n++
	}
	if cur := parseCursor(cursorRaw); cur != "" {
		lp.cursor = cur
	}
	return n, n == 0, nil
}

// parseCursor 把游标字段统一成字符串。上游可能返回字符串、整数或浮点数。
func parseCursor(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return str
	}
	var num json.Number
	if err := json.Unmarshal(raw, &num); err == nil {
		return num.String()
	}
	return strings.Trim(s, `"`)
}

// parseItem 兼容两种 item 形态：完整的信封对象，或 {key:value} 直传负载。
func (lp *longPollUpstream) parseItem(raw json.RawMessage) (longPollItem, bool) {
	var item longPollItem
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, false
	}
	if item.Data == nil {
		// 没有 data 字段时把整个对象当作负载。
		item.Data = append(json.RawMessage(nil), raw...)
	}
	if item.ID == "" {
		item.ID = fmt.Sprintf("%s-%d", lp.spec.Name, item.Seq)
	}
	return item, true
}

// mapItem 把一条长轮询条目映射为统一信封。
func (lp *longPollUpstream) mapItem(item longPollItem) Event {
	topic := item.Topic
	if topic == "" {
		topic = lp.spec.Topic
	}
	if topic == "" {
		topic = "poll." + lp.spec.Name
	}
	topic = joinTopic(lp.spec.TopicPrefix, topic)
	typ := item.Type
	if typ == "" {
		typ = "event"
	}
	ts := time.Now()
	if item.Time != "" {
		if t, err := time.Parse(time.RFC3339Nano, item.Time); err == nil {
			ts = t
		}
	}
	meta := map[string]string{"transport": "longpoll", "upstream": lp.spec.Name}
	for k, v := range item.Meta {
		meta[k] = v
	}
	data := item.Data
	if len(data) > 0 && !json.Valid(data) {
		quoted, _ := json.Marshal(string(data))
		data = json.RawMessage(`{"text":` + string(quoted) + `}`)
	}
	return Event{
		ID:     item.ID,
		Topic:  topic,
		Type:   typ,
		Source: lp.spec.Name,
		Time:   ts,
		Data:   data,
		Meta:   meta,
	}
}

// ============================================================================
// 第 14.5 节：上游适配器 —— WebSocket
// ============================================================================

// wsUpstream 以 WebSocket 客户端身份订阅上游，把上游消息桥接进中枢。
//
// 典型场景：上游是一个已有的推送服务（只提供 WebSocket 接口），而网关需要
// 把它的消息重新按 topic 分发给订阅了不同主题的下游客户端。
type wsUpstream struct {
	spec   UpstreamSpec
	cfg    *Config
	log    *slog.Logger
	m      *metrics
	health *upstreamHealth
}

func newWSUpstream(spec UpstreamSpec, cfg *Config, log *slog.Logger, m *metrics) *wsUpstream {
	return &wsUpstream{
		spec:   spec,
		cfg:    cfg,
		log:    log,
		m:      m,
		health: &upstreamHealth{name: spec.Name, kind: UpstreamWS, state: "starting"},
	}
}

// Run 阻塞运行直到 ctx 取消，内部负责重连。
func (w *wsUpstream) Run(ctx context.Context, sink func(Event)) error {
	bo := newBackoff(w.cfg.BackoffMin, w.cfg.BackoffMax)
	for {
		if ctx.Err() != nil {
			w.health.setState("stopped")
			return ctx.Err()
		}
		err := w.connectOnce(ctx, sink)
		if ctx.Err() != nil {
			w.health.setState("stopped")
			return ctx.Err()
		}
		if err == nil {
			err = io.EOF
		}
		w.health.onError(err, true)
		w.m.upstreamErrors.Add(1)
		w.m.upstreamReconnects.Add(1)
		w.log.Warn("WebSocket 上游断开，准备重连", "err", err, "url", w.spec.URL)
		wait := bo.Next()
		select {
		case <-ctx.Done():
			w.health.setState("stopped")
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// connectOnce 连接上游并消费消息直到断开。
func (w *wsUpstream) connectOnce(ctx context.Context, sink func(Event)) error {
	header := make(http.Header)
	for k, v := range w.spec.Headers {
		header.Set(k, v)
	}
	ws, _, err := dialWebSocket(ctx, w.spec.URL, header, w.cfg.DialTimeout)
	if err != nil {
		return fmt.Errorf("WebSocket 上游连接失败：%w", err)
	}
	defer ws.Close()

	w.health.onConnect()
	w.log.Info("WebSocket 上游已连接", "url", w.spec.URL)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 保活与取消唤醒：ctx 取消时关闭连接，让阻塞中的 ReadMessage 立即返回。
	go func() {
		t := time.NewTicker(w.cfg.Heartbeat)
		defer t.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-t.C:
				if err := ws.fw.writePing(nil); err != nil {
					return
				}
			}
		}
	}()
	go func() {
		<-runCtx.Done()
		_ = ws.Close()
	}()

	for {
		opcode, payload, err := ws.ReadMessage()
		if err != nil {
			return err
		}
		ev, ok := w.mapMessage(opcode, payload)
		if !ok {
			continue
		}
		w.health.onEvent(ev.ID)
		w.m.upstreamEvents.Add(1)
		sink(ev)
	}
}

// wsEnvelope 是 WebSocket 上游可能使用的 JSON 信封。
type wsEnvelope struct {
	Topic string            `json:"topic"`
	Type  string            `json:"type"`
	ID    string            `json:"id"`
	Data  json.RawMessage   `json:"data"`
	Meta  map[string]string `json:"meta"`
}

// mapMessage 把上游帧映射成统一信封。
//
// 文本帧若是「带 topic 的 JSON 对象」则按信封解析，否则整段作为负载；
// 二进制帧统一编码成 {"base64": "..."}，保证下游拿到的始终是 JSON。
func (w *wsUpstream) mapMessage(opcode byte, payload []byte) (Event, bool) {
	var (
		topic = w.spec.Topic
		typ   = "event"
		id    string
		data  json.RawMessage
		meta  map[string]string
	)

	switch opcode {
	case opBinary:
		data, _ = json.Marshal(map[string]string{"base64": base64.StdEncoding.EncodeToString(payload)})
	case opText:
		var env wsEnvelope
		if len(payload) > 0 && payload[0] == '{' && json.Unmarshal(payload, &env) == nil &&
			env.Topic != "" && len(env.Data) > 0 {
			if topic == "" {
				topic = env.Topic
			}
			if env.Type != "" {
				typ = env.Type
			}
			id = env.ID
			data = env.Data
			meta = env.Meta
		} else {
			data = append(json.RawMessage(nil), payload...)
		}
	}

	if data == nil {
		return Event{}, false
	}
	if !json.Valid(data) {
		quoted, _ := json.Marshal(string(data))
		data = json.RawMessage(`{"text":` + string(quoted) + `}`)
	}
	if topic == "" {
		topic = "ws." + w.spec.Name
	}
	topic = joinTopic(w.spec.TopicPrefix, topic)

	outMeta := map[string]string{"transport": "ws", "upstream": w.spec.Name}
	for k, v := range meta {
		outMeta[k] = v
	}
	return Event{
		ID:     id,
		Topic:  topic,
		Type:   typ,
		Source: w.spec.Name,
		Time:   time.Now(),
		Data:   data,
		Meta:   outMeta,
	}, true
}

// ============================================================================
// 第 15 节：上游管理器
// ============================================================================

// upstreamManager 负责把配置里的上游全部拉起来，并汇总健康状态。
type upstreamManager struct {
	cfg  *Config
	log  *slog.Logger
	m    *metrics
	sink func(Event)

	mu      sync.RWMutex
	runners map[string]*upstreamHealth
	order   []string
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func newUpstreamManager(cfg *Config, log *slog.Logger, m *metrics) *upstreamManager {
	return &upstreamManager{
		cfg:     cfg,
		log:     log,
		m:       m,
		runners: make(map[string]*upstreamHealth),
	}
}

// Start 启动全部上游；sink 会被并发调用，必须自身线程安全。
func (u *upstreamManager) Start(ctx context.Context, sink func(Event)) {
	u.mu.Lock()
	if u.cancel != nil {
		u.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	u.cancel = cancel
	u.sink = sink
	specs := make([]UpstreamSpec, 0, len(u.cfg.Upstreams))
	for _, spec := range u.cfg.Upstreams {
		if !spec.Disabled {
			specs = append(specs, spec)
		}
	}
	u.mu.Unlock()

	for _, spec := range specs {
		u.launch(runCtx, spec, sink)
	}
}

// launch 启动单个上游的 goroutine。
func (u *upstreamManager) launch(ctx context.Context, spec UpstreamSpec, sink func(Event)) {
	log := u.log.With("upstream", spec.Name, "kind", spec.Kind)
	var (
		health *upstreamHealth
		run    func(context.Context, func(Event)) error
	)
	switch spec.Kind {
	case UpstreamSSE:
		s := newSSEUpstream(spec, u.cfg, log, u.m)
		health, run = s.health, s.Run
	case UpstreamLongPoll:
		lp := newLongPollUpstream(spec, u.cfg, log, u.m)
		health, run = lp.health, lp.Run
	case UpstreamWS:
		w := newWSUpstream(spec, u.cfg, log, u.m)
		health, run = w.health, w.Run
	case UpstreamStatic:
		// static 源没有后台循环，事件由 /api/publish 注入。
		health = &upstreamHealth{name: spec.Name, kind: UpstreamStatic, state: "connected"}
		health.onConnect()
		u.mu.Lock()
		u.runners[spec.Name] = health
		u.order = append(u.order, spec.Name)
		u.mu.Unlock()
		return
	default:
		u.log.Warn("忽略未知上游类型", "name", spec.Name, "kind", spec.Kind)
		return
	}

	u.mu.Lock()
	u.runners[spec.Name] = health
	u.order = append(u.order, spec.Name)
	u.mu.Unlock()

	u.wg.Add(1)
	go func() {
		defer u.wg.Done()
		if err := run(ctx, sink); err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("上游退出", "err", err)
		}
	}()
}

// Health 返回所有上游的健康快照。
func (u *upstreamManager) Health() []upstreamHealthSnapshot {
	u.mu.RLock()
	defer u.mu.RUnlock()
	out := make([]upstreamHealthSnapshot, 0, len(u.order))
	for _, name := range u.order {
		if h, ok := u.runners[name]; ok {
			out = append(out, h.snapshot())
		}
	}
	return out
}

// Stop 停止所有上游并等待退出。
func (u *upstreamManager) Stop() {
	u.mu.Lock()
	cancel := u.cancel
	u.cancel = nil
	u.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	u.wg.Wait()
}

// HasStatic 判断是否存在指定 name 的 static 源。
func (u *upstreamManager) HasStatic(name string) bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	h, ok := u.runners[name]
	return ok && h.kind == UpstreamStatic
}

// NoteStaticEvent 更新 static 源的统计。
func (u *upstreamManager) NoteStaticEvent(name, id string) {
	u.mu.RLock()
	h, ok := u.runners[name]
	u.mu.RUnlock()
	if ok {
		h.onEvent(id)
	}
}

// ============================================================================
// 第 16 节：转换管道
// ============================================================================

// Transform 是事件转换的一步。返回 false 表示丢弃该事件。
type Transform interface {
	Name() string
	Apply(Event) (Event, bool)
}

// pipeline 串行执行一组 Transform。
type pipeline struct {
	steps   []Transform
	log     *slog.Logger
	m       *metrics
	enabled bool
}

func newPipeline(log *slog.Logger, m *metrics, steps ...Transform) *pipeline {
	return &pipeline{steps: steps, log: log, m: m, enabled: len(steps) > 0}
}

// Apply 依次执行转换；任一步返回 false 即丢弃。
func (p *pipeline) Apply(e Event) (Event, bool) {
	if !p.enabled {
		return e, true
	}
	for _, st := range p.steps {
		var ok bool
		e, ok = st.Apply(e)
		if !ok {
			if p.m != nil {
				p.m.transformDropped.Add(1)
			}
			if p.log != nil {
				p.log.Debug("事件被转换管道丢弃", "step", st.Name(), "topic", e.Topic, "id", e.ID)
			}
			return Event{}, false
		}
	}
	return e, true
}

// Names 返回管道步骤名，便于调试输出。
func (p *pipeline) Names() []string {
	out := make([]string, 0, len(p.steps))
	for _, st := range p.steps {
		out = append(out, st.Name())
	}
	return out
}

// --- 主题过滤 ---------------------------------------------------------------

// topicFilterTransform 用正则白名单/黑名单过滤 topic。
type topicFilterTransform struct {
	re    *regexp.Regexp
	allow bool
}

func newTopicFilterTransform(expr string, allow bool) (*topicFilterTransform, error) {
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("topic 过滤正则非法：%w", err)
	}
	return &topicFilterTransform{re: re, allow: allow}, nil
}

func (t *topicFilterTransform) Name() string { return "topic-filter" }

func (t *topicFilterTransform) Apply(e Event) (Event, bool) {
	hit := t.re.MatchString(e.Topic)
	if t.allow {
		return e, hit
	}
	return e, !hit
}

// --- 主题重命名 -------------------------------------------------------------

// topicRewriteTransform 用正则替换 topic，支持 $1 反向引用。
type topicRewriteTransform struct {
	re   *regexp.Regexp
	repl string
}

func newTopicRewriteTransform(expr, repl string) (*topicRewriteTransform, error) {
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("topic 重写正则非法：%w", err)
	}
	return &topicRewriteTransform{re: re, repl: repl}, nil
}

func (t *topicRewriteTransform) Name() string { return "topic-rewrite" }

func (t *topicRewriteTransform) Apply(e Event) (Event, bool) {
	if !t.re.MatchString(e.Topic) {
		return e, true
	}
	e.Topic = normalizeTopic(t.re.ReplaceAllString(e.Topic, t.repl))
	return e, e.Topic != ""
}

// --- 脱敏 -------------------------------------------------------------------

// redactTransform 把负载里指定字段的值替换为 "***"。
//
// 只在顶层与嵌套的对象里替换，数组会递归处理。若是标量负载则原样返回。
type redactTransform struct {
	keys map[string]struct{}
}

func newRedactTransform(keys []string) *redactTransform {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[strings.ToLower(strings.TrimSpace(k))] = struct{}{}
	}
	return &redactTransform{keys: m}
}

func (t *redactTransform) Name() string { return "redact" }

func (t *redactTransform) Apply(e Event) (Event, bool) {
	if len(e.Data) == 0 || len(t.keys) == 0 {
		return e, true
	}
	var v any
	if err := json.Unmarshal(e.Data, &v); err != nil {
		return e, true
	}
	changed := redactValue(v, t.keys)
	if !changed {
		return e, true
	}
	b, err := json.Marshal(v)
	if err != nil {
		return e, true
	}
	e.Data = b
	return e, true
}

// redactValue 递归地把命中 key 的值改成 "***"，返回是否有改动。
func redactValue(v any, keys map[string]struct{}) bool {
	changed := false
	switch node := v.(type) {
	case map[string]any:
		for k, val := range node {
			if _, hit := keys[strings.ToLower(k)]; hit {
				node[k] = "***"
				changed = true
				continue
			}
			if redactValue(val, keys) {
				changed = true
			}
		}
	case []any:
		for i := range node {
			if redactValue(node[i], keys) {
				changed = true
			}
		}
	}
	return changed
}

// --- 附加元数据 -------------------------------------------------------------

// metaTransform 给每个事件追加固定元数据（租户、环境等）。
type metaTransform struct {
	kv map[string]string
}

func newMetaTransform(kv map[string]string) *metaTransform {
	c := make(map[string]string, len(kv))
	for k, v := range kv {
		c[k] = v
	}
	return &metaTransform{kv: c}
}

func (t *metaTransform) Name() string { return "add-meta" }

func (t *metaTransform) Apply(e Event) (Event, bool) {
	if len(t.kv) == 0 {
		return e, true
	}
	if e.Meta == nil {
		e.Meta = make(map[string]string, len(t.kv))
	}
	for k, v := range t.kv {
		if _, exists := e.Meta[k]; !exists {
			e.Meta[k] = v
		}
	}
	return e, true
}

// --- 类型映射 ---------------------------------------------------------------

// typeTransform 把上游的 type 归一化到网关对外约定的类型集合。
type typeTransform struct {
	mapping map[string]string
	allowed map[string]struct{}
}

func newTypeTransform(mapping map[string]string, allowed []string) *typeTransform {
	m := make(map[string]string, len(mapping))
	for k, v := range mapping {
		m[strings.ToLower(k)] = v
	}
	var set map[string]struct{}
	if len(allowed) > 0 {
		set = make(map[string]struct{}, len(allowed))
		for _, a := range allowed {
			set[a] = struct{}{}
		}
	}
	return &typeTransform{mapping: m, allowed: set}
}

func (t *typeTransform) Name() string { return "type-map" }

func (t *typeTransform) Apply(e Event) (Event, bool) {
	if v, ok := t.mapping[strings.ToLower(e.Type)]; ok {
		e.Type = v
	}
	if t.allowed != nil {
		if _, ok := t.allowed[e.Type]; !ok {
			e.Type = "event"
		}
	}
	return e, true
}

// --- 去重 -------------------------------------------------------------------

// dedupeTransform 按事件 ID 去重，保留窗口内最近出现过的事件 ID。
type dedupeTransform struct {
	mu     sync.Mutex
	ttl    time.Duration
	max    int
	seen   map[string]time.Time
	order  []string
	lastGC time.Time
}

func newDedupeTransform(ttl time.Duration, max int) *dedupeTransform {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if max <= 0 {
		max = 100000
	}
	return &dedupeTransform{ttl: ttl, max: max, seen: make(map[string]time.Time)}
}

func (t *dedupeTransform) Name() string { return "dedupe" }

func (t *dedupeTransform) Apply(e Event) (Event, bool) {
	if e.ID == "" {
		return e, true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if now.Sub(t.lastGC) > t.ttl/2 {
		t.gcLocked(now)
	}
	if at, ok := t.seen[e.ID]; ok && now.Sub(at) < t.ttl {
		return e, false
	}
	t.seen[e.ID] = now
	t.order = append(t.order, e.ID)
	if len(t.order) > t.max {
		t.dropOldestLocked()
	}
	return e, true
}

func (t *dedupeTransform) gcLocked(now time.Time) {
	t.lastGC = now
	cutoff := now.Add(-t.ttl)
	for len(t.order) > 0 {
		id := t.order[0]
		at, ok := t.seen[id]
		if ok && at.After(cutoff) {
			break
		}
		delete(t.seen, id)
		t.order = t.order[1:]
	}
}

func (t *dedupeTransform) dropOldestLocked() {
	n := len(t.order) / 4
	if n < 1 {
		n = 1
	}
	for i := 0; i < n && len(t.order) > 0; i++ {
		delete(t.seen, t.order[0])
		t.order = t.order[1:]
	}
}

// --- 限速 -------------------------------------------------------------------

// rateLimitTransform 对每个 topic 做简单令牌桶限速，超出部分直接丢弃。
type rateLimitTransform struct {
	mu        sync.Mutex
	perSecond int
	burst     int
	buckets   map[string]*tokenBucket
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

func newRateLimitTransform(perSecond int) *rateLimitTransform {
	if perSecond <= 0 {
		perSecond = 1000
	}
	return &rateLimitTransform{
		perSecond: perSecond,
		burst:     perSecond,
		buckets:   make(map[string]*tokenBucket),
	}
}

func (t *rateLimitTransform) Name() string { return "rate-limit" }

func (t *rateLimitTransform) Apply(e Event) (Event, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	b, ok := t.buckets[e.Topic]
	if !ok {
		b = &tokenBucket{tokens: float64(t.burst), last: now}
		t.buckets[e.Topic] = b
		if len(t.buckets) > 100000 {
			// 极端 topic 爆炸场景，直接重置，避免内存泄漏。
			t.buckets = map[string]*tokenBucket{e.Topic: b}
		}
	}
	elapsed := now.Sub(b.last).Seconds()
	b.last = now
	b.tokens += elapsed * float64(t.perSecond)
	if b.tokens > float64(t.burst) {
		b.tokens = float64(t.burst)
	}
	if b.tokens < 1 {
		return e, false
	}
	b.tokens--
	return e, true
}

// --- 负载大小限制 -----------------------------------------------------------

// maxPayloadTransform 丢弃负载过大的事件。
type maxPayloadTransform struct {
	max int
}

func newMaxPayloadTransform(max int) *maxPayloadTransform {
	if max <= 0 {
		max = 1 << 20
	}
	return &maxPayloadTransform{max: max}
}

func (t *maxPayloadTransform) Name() string { return "max-payload" }

func (t *maxPayloadTransform) Apply(e Event) (Event, bool) {
	if len(e.Data) > t.max {
		return e, false
	}
	return e, true
}

// ============================================================================
// 第 17 节：会话
// ============================================================================

// session 表示一个已建立的下游 WebSocket 客户端。
type session struct {
	id      string
	ws      *wsConn
	hub     *hub
	cfg     *Config
	log     *slog.Logger
	m       *metrics
	matcher *topicMatcher
	inLimit *msgLimiter

	mu       sync.Mutex
	subs     []string
	lastAck  uint64
	lagged   atomic.Bool
	lastSent atomic.Uint64

	send      chan []byte
	done      chan struct{}
	closeOnce sync.Once
	closeMu   sync.Mutex
	closeCode int
	closeText string

	connectedAt time.Time
	protocol    string
	origin      string
	userAgent   string
	remoteAddr  string
}

func newSession(id string, ws *wsConn, h *hub, cfg *Config, log *slog.Logger, m *metrics) *session {
	return &session{
		id:          id,
		ws:          ws,
		hub:         h,
		cfg:         cfg,
		log:         log.With("session", id),
		m:           m,
		matcher:     newTopicMatcher(),
		inLimit:     newMsgLimiter(cfg.MaxClientMsgPerSec),
		send:        make(chan []byte, cfg.SendQueue),
		done:        make(chan struct{}),
		connectedAt: time.Now(),
	}
}

// Close 请求关闭会话。可重复调用；只有第一次的 code/reason 生效。
func (s *session) Close(code int, reason string) {
	s.closeOnce.Do(func() {
		s.closeMu.Lock()
		s.closeCode = code
		s.closeText = reason
		s.closeMu.Unlock()
		close(s.done)
	})
}

// closeInfo 返回关闭码与原因。
func (s *session) closeInfo() (int, string) {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return s.closeCode, s.closeText
}

// enqueue 尝试把一条已编码的下行消息放进发送队列。
//
// 背压策略：队列满时丢弃最旧的一条（保证新事件不丢），并标记 lagged，
// 写协程在队列排空后补发一条 resync 控制消息，提示客户端用 lastSeq 补齐。
func (s *session) enqueue(payload []byte) bool {
	select {
	case s.send <- payload:
		return true
	default:
	}
	// 丢弃最旧一条后重试。
	select {
	case <-s.send:
		s.lagged.Store(true)
		if s.m != nil {
			s.m.droppedEvents.Add(1)
		}
	default:
	}
	select {
	case s.send <- payload:
		return true
	default:
		s.lagged.Store(true)
		if s.m != nil {
			s.m.droppedEvents.Add(1)
		}
		return false
	}
}

// sendControl 序列化并投递一条控制消息；控制消息不参与背压丢弃。
func (s *session) sendControl(msg serverMessage) {
	b, err := json.Marshal(msg)
	if err != nil {
		s.log.Warn("序列化控制消息失败", "err", err, "op", msg.Op)
		return
	}
	select {
	case s.send <- b:
	case <-s.done:
	default:
		// 队列满时控制消息也丢，但至少计数，便于观测。
		if s.m != nil {
			s.m.droppedEvents.Add(1)
		}
	}
}

// Run 启动读协程与写协程，阻塞直到连接结束。
func (s *session) Run(info *handshakeInfo) {
	if info != nil {
		s.protocol = info.Protocol
		s.origin = info.Origin
		s.userAgent = info.UserAgent
		s.remoteAddr = info.RemoteAddr
	}
	if s.m != nil {
		s.m.sessionsActive.Add(1)
		s.m.sessionsTotal.Add(1)
	}
	defer func() {
		if s.m != nil {
			s.m.sessionsActive.Add(-1)
		}
		s.hub.remove(s)
		_ = s.ws.Close()
		s.log.Info("会话结束",
			"duration", time.Since(s.connectedAt).Round(time.Millisecond),
			"subs", s.subCount(),
			"lastAck", s.ackedSeq(),
			"dropped", s.lagged.Load(),
		)
	}()

	s.sendControl(serverMessage{
		Op:          "welcome",
		Session:     s.id,
		ServerSeq:   s.hub.currentSeq(),
		HeartbeatMs: s.cfg.Heartbeat.Milliseconds(),
		Ts:          time.Now().UnixMilli(),
	})

	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		s.writePump()
	}()

	s.readLoop()
	s.Close(closeNormal, "服务端读取循环结束")
	<-pumpDone
}

// writePump 是唯一允许写数据的协程。
func (s *session) writePump() {
	hb := time.NewTicker(s.cfg.Heartbeat)
	defer hb.Stop()
	idleEvery := s.cfg.Heartbeat / 2
	if idleEvery <= 0 {
		idleEvery = time.Second
	}
	idleCheck := time.NewTicker(idleEvery)
	defer idleCheck.Stop()

	for {
		select {
		case <-s.done:
			s.drainAndClose()
			return
		case <-hb.C:
			payload := []byte(strconv.FormatInt(time.Now().UnixNano(), 10))
			if err := s.ws.fw.writePing(payload); err != nil {
				s.Close(closeGoingAway, "心跳写失败")
				s.drainAndClose()
				return
			}
			if s.m != nil {
				s.m.pingSent.Add(1)
			}
		case <-idleCheck.C:
			if s.cfg.IdleTimeout > 0 && time.Since(s.ws.LastPong()) > s.cfg.IdleTimeout {
				s.log.Info("空闲超时，关闭会话")
				s.Close(closeGoingAway, "空闲超时")
				s.drainAndClose()
				return
			}
		case payload, ok := <-s.send:
			if !ok {
				s.drainAndClose()
				return
			}
			if err := s.writePayload(payload); err != nil {
				s.log.Debug("写帧失败", "err", err)
				s.Close(closeInternalError, "写失败")
				s.drainAndClose()
				return
			}
			// 队列排空后如果曾发生背压，提示客户端补拉。
			if s.lagged.Load() && len(s.send) == 0 {
				s.lagged.Store(false)
				if b, err := json.Marshal(serverMessage{
					Op:     "resync",
					From:   s.lastSent.Load(),
					Reason: "backpressure",
					Ts:     time.Now().UnixMilli(),
				}); err == nil {
					_ = s.writePayload(b)
				}
			}
		}
	}
}

// writePayload 写一条文本帧并更新最后发送序号（尽力提取 seq 字段）。
func (s *session) writePayload(payload []byte) error {
	if err := s.ws.fw.writeText(payload, int(s.cfg.MaxFramePayload)); err != nil {
		return err
	}
	if s.m != nil {
		s.m.messagesOut.Add(1)
	}
	return nil
}

// drainAndClose 尽量把队列里已排队的消息发完，再发关闭帧。
func (s *session) drainAndClose() {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case payload := <-s.send:
			if err := s.writePayload(payload); err != nil {
				break
			}
		default:
			goto finish
		}
	}
finish:
	code, reason := s.closeInfo()
	if err := s.ws.fw.writeClose(code, reason); err != nil {
		s.log.Debug("发送关闭帧失败", "err", err)
	} else if s.m != nil && code != closeNormal {
		s.m.closedByServer.Add(1)
	}
}

// readLoop 读取并处理客户端消息，直到出错。
func (s *session) readLoop() {
	for {
		opcode, payload, err := s.ws.ReadMessage()
		if err != nil {
			if ce, ok := IsCloseError(err); ok {
				if ce.Code >= 1000 && ce.Code != closeNormal && ce.Code != closeGoingAway {
					if s.m != nil {
						s.m.protocolErrors.Add(1)
					}
					s.log.Info("客户端异常关闭", "code", ce.Code, "reason", ce.Reason)
				}
				s.Close(0, "")
				return
			}
			s.log.Debug("读循环结束", "err", err)
			s.Close(closeAbnormal, "读失败")
			return
		}
		if opcode != opText {
			// 二进制消息不支持。
			s.sendControl(serverMessage{Op: "error", Code: errCodeBadRequest, Message: "仅支持文本帧"})
			s.Close(closeUnsupportedData, "仅支持文本帧")
			return
		}
		if !s.inLimit.Allow() {
			if s.m != nil {
				s.m.protocolErrors.Add(1)
			}
			s.sendControl(serverMessage{Op: "error", Code: errCodeRateLimited, Message: "上行消息过于频繁"})
			s.Close(closePolicyViolation, "上行消息过于频繁")
			return
		}
		s.handleClientMessage(payload)
		select {
		case <-s.done:
			return
		default:
		}
	}
}

// clientMessage 是下游控制协议的请求体。
type clientMessage struct {
	Op      string          `json:"op"`
	Topics  []string        `json:"topics"`
	LastSeq *uint64         `json:"lastSeq"`
	Topic   string          `json:"topic"`
	Data    json.RawMessage `json:"data"`
	TS      int64           `json:"ts"`
	Ack     uint64          `json:"ack"`
}

// serverMessage 是下行消息。Event 为嵌入指针，非空时其字段会展平到顶层。
type serverMessage struct {
	Op          string   `json:"op"`
	Session     string   `json:"session,omitempty"`
	ServerSeq   uint64   `json:"serverSeq,omitempty"`
	HeartbeatMs int64    `json:"heartbeatMs,omitempty"`
	Topics      []string `json:"topics,omitempty"`
	Matched     int      `json:"matched,omitempty"`
	Ts          int64    `json:"ts,omitempty"`
	From        uint64   `json:"from,omitempty"`
	Reason      string   `json:"reason,omitempty"`
	Code        int      `json:"code,omitempty"`
	Message     string   `json:"message,omitempty"`
	Stats       any      `json:"stats,omitempty"`
	*Event
}

// handleClientMessage 解析并分发一条下行控制消息。
func (s *session) handleClientMessage(payload []byte) {
	var msg clientMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		s.sendControl(serverMessage{Op: "error", Code: errCodeBadRequest, Message: "请求不是合法 JSON：" + err.Error()})
		return
	}
	msg.Op = strings.ToLower(strings.TrimSpace(msg.Op))
	switch msg.Op {
	case "subscribe":
		s.handleSubscribe(msg)
	case "unsubscribe":
		s.handleUnsubscribe(msg)
	case "ping":
		s.sendControl(serverMessage{Op: "pong", Ts: msg.TS})
	case "publish":
		s.handlePublish(msg)
	case "ack":
		s.mu.Lock()
		if msg.Ack > s.lastAck {
			s.lastAck = msg.Ack
		}
		s.mu.Unlock()
	case "stats":
		s.sendControl(serverMessage{Op: "stats", Stats: s.hub.stats()})
	case "":
		s.sendControl(serverMessage{Op: "error", Code: errCodeBadRequest, Message: "缺少 op"})
	default:
		s.sendControl(serverMessage{Op: "error", Code: errCodeUnknownOp, Message: "未知 op：" + msg.Op})
	}
}

// handleSubscribe 处理订阅请求，并按 lastSeq 补发。
func (s *session) handleSubscribe(msg clientMessage) {
	if len(msg.Topics) == 0 {
		s.sendControl(serverMessage{Op: "error", Code: errCodeBadRequest, Message: "subscribe 缺少 topics"})
		return
	}
	s.mu.Lock()
	for _, t := range msg.Topics {
		if len(s.subs) >= s.cfg.MaxSubsPerSession {
			s.mu.Unlock()
			s.sendControl(serverMessage{Op: "error", Code: errCodeTooManySubs, Message: "订阅数超过上限"})
			return
		}
		if err := validPattern(t, s.cfg.MaxTopicLen); err != nil {
			s.mu.Unlock()
			s.sendControl(serverMessage{Op: "error", Code: errCodeBadTopic, Message: err.Error()})
			return
		}
		pat := normalizeTopic(t)
		if _, err := s.matcher.Add(pat); err != nil {
			s.mu.Unlock()
			s.sendControl(serverMessage{Op: "error", Code: errCodeBadTopic, Message: err.Error()})
			return
		}
		if !containsString(s.subs, pat) {
			s.subs = append(s.subs, pat)
		}
	}
	s.mu.Unlock()

	s.hub.reindex(s)

	if s.m != nil {
		s.m.subscribes.Add(1)
	}
	s.sendControl(serverMessage{Op: "subscribed", Topics: msg.Topics, Matched: s.subCount(), Ts: time.Now().UnixMilli()})

	if msg.LastSeq != nil {
		s.replaySince(*msg.LastSeq)
	}
}

// replaySince 从补发缓冲里取 seq > after 的事件发给客户端。
func (s *session) replaySince(after uint64) {
	events := s.hub.replay.Since(after)
	if len(events) == 0 {
		return
	}
	sent := 0
	for _, ev := range events {
		if !s.matcher.MatchAny(ev.Topic) {
			continue
		}
		if !s.deliverEvent(ev) {
			break
		}
		sent++
	}
	if sent > 0 && s.m != nil {
		s.m.replayedEvents.Add(int64(sent))
	}
	s.sendControl(serverMessage{Op: "replayed", From: after, Matched: sent, Ts: time.Now().UnixMilli()})
}

// handleUnsubscribe 处理退订请求。
func (s *session) handleUnsubscribe(msg clientMessage) {
	if len(msg.Topics) == 0 {
		s.sendControl(serverMessage{Op: "error", Code: errCodeBadRequest, Message: "unsubscribe 缺少 topics"})
		return
	}
	s.mu.Lock()
	for _, t := range msg.Topics {
		pat := normalizeTopic(t)
		s.matcher.Remove(pat)
		s.subs = removeString(s.subs, pat)
	}
	remaining := append([]string(nil), s.subs...)
	s.mu.Unlock()
	s.hub.reindex(s)
	if s.m != nil {
		s.m.unsubscribes.Add(1)
	}
	s.sendControl(serverMessage{Op: "unsubscribed", Topics: msg.Topics, Matched: len(remaining)})
}

// handlePublish 允许客户端上行投递事件（需配置允许）。
func (s *session) handlePublish(msg clientMessage) {
	if !s.cfg.AllowPublish {
		s.sendControl(serverMessage{Op: "error", Code: errCodePublishDenied, Message: "服务端未开放 publish"})
		return
	}
	if len(msg.Data) > s.cfg.MaxPublishBytes {
		s.sendControl(serverMessage{Op: "error", Code: errCodePayloadTooBig, Message: "publish 负载过大"})
		return
	}
	ev := Event{
		Topic:  msg.Topic,
		Type:   "event",
		Source: "client:" + s.id,
		Time:   time.Now(),
		Data:   msg.Data,
	}
	if err := ev.Validate(s.cfg.MaxTopicLen); err != nil {
		s.sendControl(serverMessage{Op: "error", Code: errCodeBadTopic, Message: err.Error()})
		return
	}
	seq := s.hub.Publish(ev)
	s.sendControl(serverMessage{Op: "published", ServerSeq: seq})
}

// deliverEvent 把事件编码后投递到发送队列。
func (s *session) deliverEvent(ev Event) bool {
	if ev.Seq > 0 {
		s.lastSent.Store(ev.Seq)
	}
	b, err := json.Marshal(serverMessage{Op: "event", Event: &ev})
	if err != nil {
		s.log.Warn("序列化事件失败", "err", err)
		return true
	}
	return s.enqueue(b)
}

// subCount 返回订阅数。
func (s *session) subCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

// subPatterns 返回订阅模式副本。
func (s *session) subPatterns() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.subs))
	copy(out, s.subs)
	return out
}

// ackedSeq 返回最近一次 ack 的 seq。
func (s *session) ackedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastAck
}

// sessionInfo 是会话的只读快照。
type sessionInfo struct {
	ID          string   `json:"id"`
	RemoteAddr  string   `json:"remoteAddr"`
	Origin      string   `json:"origin,omitempty"`
	UserAgent   string   `json:"userAgent,omitempty"`
	Protocol    string   `json:"protocol,omitempty"`
	Topics      []string `json:"topics"`
	ConnectedAt string   `json:"connectedAt"`
	LastAck     uint64   `json:"lastAck"`
	Lagging     bool     `json:"lagging"`
}

func (s *session) info() sessionInfo {
	return sessionInfo{
		ID:          s.id,
		RemoteAddr:  s.remoteAddr,
		Origin:      s.origin,
		UserAgent:   s.userAgent,
		Protocol:    s.protocol,
		Topics:      s.subPatterns(),
		ConnectedAt: s.connectedAt.Format(time.RFC3339Nano),
		LastAck:     s.ackedSeq(),
		Lagging:     s.lagged.Load(),
	}
}

// containsString / removeString / indexString 是小的字符串切片工具。

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func removeString(list []string, s string) []string {
	out := list[:0]
	for _, v := range list {
		if v != s {
			out = append(out, v)
		}
	}
	return out
}

// ============================================================================
// 第 18 节：分发中枢
// ============================================================================

// hub 维护全部会话与订阅索引，并负责事件的序号分配与扇出。
//
// 索引结构是「订阅模式 -> 会话集合」：发布时只需遍历「不同模式」的数量，
// 而不是「会话」的数量。典型部署里模式通常只有几个到几十个，因此这是
// 一个简单而有效的优化。
type hub struct {
	cfg      *Config
	log      *slog.Logger
	m        *metrics
	replay   *replayBuffer
	pipeline *pipeline

	pubMu sync.Mutex // 保证 seq 分配与补发写入的顺序一致
	seq   uint64

	mu       sync.RWMutex
	sessions map[string]*session
	index    map[string]map[*session]struct{}
	patSegs  map[string][]string
	closed   bool

	// notifyCh 用于唤醒「拉模式」下游（SSE / 长轮询）：
	// 每次有新事件就关闭旧 channel 再换新的，等价于一次广播。
	notifyMu sync.Mutex
	notifyCh chan struct{}
}

func newHub(cfg *Config, log *slog.Logger, m *metrics, replay *replayBuffer, p *pipeline) *hub {
	return &hub{
		cfg:      cfg,
		log:      log,
		m:        m,
		replay:   replay,
		pipeline: p,
		sessions: make(map[string]*session),
		index:    make(map[string]map[*session]struct{}),
		patSegs:  make(map[string][]string),
		notifyCh: make(chan struct{}),
	}
}

// add 注册会话；超过上限时返回 false。
func (h *hub) add(s *session) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	if len(h.sessions) >= h.cfg.MaxSessions {
		return false
	}
	h.sessions[s.id] = s
	return true
}

// remove 注销会话并从索引里摘除。
func (h *hub) remove(s *session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.sessions, s.id)
	for _, pat := range s.subPatterns() {
		if set, ok := h.index[pat]; ok {
			delete(set, s)
			if len(set) == 0 {
				delete(h.index, pat)
				delete(h.patSegs, pat)
			}
		}
	}
}

// reindex 重建某个会话的索引项。订阅/退订后调用。
//
// 先整体摘除再整体加入，避免增量维护带来的状态漂移。
func (h *hub) reindex(s *session) {
	patterns := s.subPatterns()
	h.mu.Lock()
	defer h.mu.Unlock()
	for pat, set := range h.index {
		delete(set, s)
		if len(set) == 0 {
			delete(h.index, pat)
			delete(h.patSegs, pat)
		}
	}
	for _, pat := range patterns {
		set, ok := h.index[pat]
		if !ok {
			set = make(map[*session]struct{})
			h.index[pat] = set
			h.patSegs[pat] = strings.Split(pat, ".")
		}
		set[s] = struct{}{}
	}
}

// currentSeq 返回已分配的最大序号。
func (h *hub) currentSeq() uint64 {
	h.pubMu.Lock()
	defer h.pubMu.Unlock()
	return h.seq
}

// Publish 把一个上游事件投递到中枢，返回分配到的 seq。
//
// 流程：转换管道 -> 校验 -> 分配 seq -> 写入补发缓冲 -> 按订阅扇出。
// 该函数不会阻塞在某个慢客户端上（下发队列是非阻塞写入）。
func (h *hub) Publish(e Event) uint64 {
	if transformed, ok := h.pipeline.Apply(e); ok {
		e = transformed
	} else {
		return 0
	}
	if err := e.Validate(h.cfg.MaxTopicLen); err != nil {
		h.log.Debug("丢弃非法事件", "err", err, "topic", e.Topic, "source", e.Source)
		return 0
	}
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	if e.Type == "" {
		e.Type = "event"
	}

	h.pubMu.Lock()
	h.seq++
	e.Seq = h.seq
	h.replay.Append(e)
	h.pubMu.Unlock()

	h.fanout(e)
	h.wake()
	return e.Seq
}

// wake 唤醒所有等待新事件的下游。
func (h *hub) wake() {
	h.notifyMu.Lock()
	close(h.notifyCh)
	h.notifyCh = make(chan struct{})
	h.notifyMu.Unlock()
}

// waitChan 返回一个「有新事件时会被关闭」的 channel。
func (h *hub) waitChan() <-chan struct{} {
	h.notifyMu.Lock()
	defer h.notifyMu.Unlock()
	return h.notifyCh
}

// fanout 按订阅索引把事件分发给命中的会话（同一会话只收一次）。
func (h *hub) fanout(e Event) {
	h.mu.RLock()
	if h.closed || len(h.index) == 0 {
		h.mu.RUnlock()
		if h.m != nil {
			h.m.pubSubDropped.Add(1)
		}
		h.log.Debug("事件没有订阅者", "topic", e.Topic, "seq", e.Seq)
		return
	}
	targets := make(map[*session]struct{}, 8)
	for pat, set := range h.index {
		segs := h.patSegs[pat]
		if matchSegments(segs, strings.Split(normalizeTopic(e.Topic), ".")) {
			for s := range set {
				targets[s] = struct{}{}
			}
		}
	}
	h.mu.RUnlock()

	for s := range targets {
		s.deliverEvent(e.Clone())
	}
}

// broadcast 把一条控制类消息告知所有会话（例如服务即将重启）。
func (h *hub) broadcast(msg serverMessage) {
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	h.mu.RLock()
	sessions := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	h.mu.RUnlock()
	for _, s := range sessions {
		s.enqueue(b)
	}
}

// shutdown 关闭全部会话并拒绝后续注册。
func (h *hub) shutdown(reason string) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	sessions := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	h.mu.Unlock()

	for _, s := range sessions {
		s.sendControl(serverMessage{Op: "shutdown", Reason: reason, Ts: time.Now().UnixMilli()})
		s.Close(closeShutdown, reason)
	}
}

// sessionCount 返回当前会话数。
func (h *hub) sessionCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.sessions)
}

// patternCount 返回不同订阅模式的数量。
func (h *hub) patternCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.index)
}

// hubStats 是 /healthz 与 stats 控制消息的统计结构。
type hubStats struct {
	UptimeSeconds int64    `json:"uptimeSeconds"`
	Sessions      int      `json:"sessions"`
	Patterns      int      `json:"patterns"`
	ServerSeq     uint64   `json:"serverSeq"`
	ReplaySize    int      `json:"replaySize"`
	ReplayCount   int      `json:"replayCount"`
	ReplayMinSeq  uint64   `json:"replayMinSeq"`
	ReplayMaxSeq  uint64   `json:"replayMaxSeq"`
	Pipeline      []string `json:"pipeline,omitempty"`
	HeartbeatMs   int64    `json:"heartbeatMs"`
	IdleTimeoutMs int64    `json:"idleTimeoutMs"`
	MaxSessions   int      `json:"maxSessions"`
	AllowPublish  bool     `json:"allowPublish"`
}

func (h *hub) stats() hubStats {
	minSeq, maxSeq := h.replay.Bounds()
	return hubStats{
		UptimeSeconds: int64(time.Since(h.m.startedAt).Seconds()),
		Sessions:      h.sessionCount(),
		Patterns:      h.patternCount(),
		ServerSeq:     h.currentSeq(),
		ReplaySize:    h.cfg.ReplaySize,
		ReplayCount:   h.replay.Len(),
		ReplayMinSeq:  minSeq,
		ReplayMaxSeq:  maxSeq,
		Pipeline:      h.pipeline.Names(),
		HeartbeatMs:   h.cfg.Heartbeat.Milliseconds(),
		IdleTimeoutMs: h.cfg.IdleTimeout.Milliseconds(),
		MaxSessions:   h.cfg.MaxSessions,
		AllowPublish:  h.cfg.AllowPublish,
	}
}

// sessionsSnapshot 返回全部会话信息，按连接时间排序。
func (h *hub) sessionsSnapshot() []sessionInfo {
	h.mu.RLock()
	out := make([]sessionInfo, 0, len(h.sessions))
	for _, s := range h.sessions {
		out = append(out, s.info())
	}
	h.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ConnectedAt < out[j].ConnectedAt })
	return out
}

// patternsSnapshot 返回「模式 -> 会话数」的映射，便于排障。
func (h *hub) patternsSnapshot() map[string]int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make(map[string]int, len(h.index))
	for pat, set := range h.index {
		out[pat] = len(set)
	}
	return out
}

// ============================================================================
// 第 19 节：网关（组装 + HTTP 路由）
// ============================================================================

// gateway 把中枢、上游管理器与 HTTP 服务组装在一起。
type gateway struct {
	cfg       *Config
	log       *slog.Logger
	m         *metrics
	hub       *hub
	upstreams *upstreamManager
	listener  net.Listener
	demoSrv   *demoService
	srv       *http.Server
	startedAt time.Time
}

// newGateway 构造网关（不启动）。
func newGateway(cfg *Config, log *slog.Logger) (*gateway, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	m := newMetrics()
	replay := newReplayBuffer(cfg.ReplaySize, cfg.ReplayTTL)
	pipe := buildPipeline(cfg, log, m)
	g := &gateway{
		cfg:       cfg,
		log:       log,
		m:         m,
		hub:       newHub(cfg, log, m, replay, pipe),
		startedAt: time.Now(),
	}
	g.upstreams = newUpstreamManager(cfg, log, m)
	return g, nil
}

// buildPipeline 根据配置构造转换管道。
//
// 这里故意用一组「显式规则」而不是可插拔脚本，保证行为可预测、可审计。
func buildPipeline(cfg *Config, log *slog.Logger, m *metrics) *pipeline {
	var steps []Transform
	steps = append(steps, newMaxPayloadTransform(1<<20))
	steps = append(steps, newDedupeTransform(5*time.Minute, 50000))
	steps = append(steps, newRateLimitTransform(5000))
	steps = append(steps, newRedactTransform([]string{"password", "token", "secret", "authorization", "cookie", "api_key", "apiKey"}))
	steps = append(steps, newMetaTransform(map[string]string{"gateway": programName, "version": programVersion}))
	steps = append(steps, newTypeTransform(map[string]string{
		"message":  "event",
		"update":   "event",
		"created":  "event",
		"deleted":  "event",
		"warning":  "alert",
		"critical": "alert",
	}, []string{"event", "alert", "system", "control"}))
	// 预置一条示例规则：把上游的 "ingest.*" 重命名为 "public.*"（可按需启用）。
	if expr, err := newTopicFilterTransform(`^internal\.`, false); err == nil {
		steps = append(steps, expr)
	}
	return newPipeline(log, m, steps...)
}

// routes 组装 HTTP 路由表。
func (g *gateway) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(g.cfg.Path, g.handleWS)
	if g.cfg.Path != "/ws" {
		// 始终额外提供 /ws，便于按约定路径直接接入。
		mux.HandleFunc("/ws", g.handleWS)
	}
	mux.HandleFunc("/api/publish", g.handlePublish)
	mux.HandleFunc("/api/events", g.handleEvents)
	mux.HandleFunc("/api/sse", g.handleSSE)
	mux.HandleFunc("/healthz", g.handleHealth)
	mux.HandleFunc("/", g.handleIndex)
	if g.cfg.EnableMetrics {
		mux.HandleFunc("/metrics", g.handleMetrics)
	}
	if g.cfg.EnableDebugAPI {
		mux.HandleFunc("/debug/state", g.handleDebugState)
		mux.HandleFunc("/debug/sessions", g.handleDebugSessions)
	}
	if g.cfg.Demo {
		g.demoSrv = newDemoService(g.log)
		mux.HandleFunc("/demo/sse", g.demoSrv.handleSSE)
		mux.HandleFunc("/demo/poll", g.demoSrv.handlePoll)
		mux.HandleFunc("/demo/publish", g.demoSrv.handlePublish)
	}
	return g.withMiddleware(mux)
}

// withMiddleware 添加访问日志、panic 恢复与基础安全响应头。
func (g *gateway) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() {
			if rec := recover(); rec != nil {
				g.log.Error("HTTP handler panic", "panic", rec, "path", r.URL.Path)
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
			g.log.Debug("http", "method", r.Method, "path", r.URL.Path,
				"remote", r.RemoteAddr, "dur", time.Since(start).Round(time.Microsecond))
		}()
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Server", programName+"/"+programVersion)
		next.ServeHTTP(w, r)
	})
}

// Listen 绑定端口（若配置为 :0 可拿到实际端口）。
func (g *gateway) Listen() error {
	ln, err := net.Listen("tcp", g.cfg.Addr)
	if err != nil {
		return err
	}
	g.listener = ln
	return nil
}

// Addr 返回实际监听地址。
func (g *gateway) Addr() string {
	if g.listener == nil {
		return g.cfg.Addr
	}
	return g.listener.Addr().String()
}

// Serve 启动 HTTP 服务与上游订阅，阻塞直到出错或被关闭。
func (g *gateway) Serve(ctx context.Context) error {
	if g.listener == nil {
		if err := g.Listen(); err != nil {
			return err
		}
	}
	if g.cfg.Demo {
		g.installDemoUpstreams()
	}
	g.upstreams.Start(ctx, func(e Event) { g.hub.Publish(e) })
	g.hub.log.Info("网关已启动",
		"addr", g.Addr(),
		"path", g.cfg.Path,
		"upstreams", len(g.cfg.Upstreams),
		"replay", g.cfg.ReplaySize,
		"pipeline", g.hub.pipeline.Names(),
	)

	g.srv = &http.Server{
		Handler:           g.routes(),
		ReadHeaderTimeout: g.cfg.HandshakeTimeout,
		// 不设 WriteTimeout：WebSocket 是长连接，写超时由 frameWriter 控制。
		IdleTimeout: 120 * time.Second,
		ErrorLog:    nil,
	}
	err := g.srv.Serve(g.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown 优雅关闭：通知客户端、关闭会话、停止上游、关闭监听。
func (g *gateway) Shutdown(ctx context.Context) error {
	g.log.Info("开始优雅关闭")
	g.hub.shutdown("gateway shutting down")
	g.upstreams.Stop()
	var err error
	if g.srv != nil {
		err = g.srv.Shutdown(ctx)
	}
	g.log.Info("网关已关闭")
	return err
}

// handleWS 处理 WebSocket 升级与会话生命周期。
func (g *gateway) handleWS(w http.ResponseWriter, r *http.Request) {
	if !authorizeRequest(r, g.cfg.Tokens) {
		g.m.handshakeFail.Add(1)
		w.Header().Set("WWW-Authenticate", `Bearer realm="wsgateway"`)
		http.Error(w, "缺少或无效的访问令牌", http.StatusUnauthorized)
		return
	}
	if g.hub.sessionCount() >= g.cfg.MaxSessions {
		g.m.handshakeFail.Add(1)
		http.Error(w, "会话数已达上限", http.StatusServiceUnavailable)
		return
	}
	ws, info, err := upgradeWebSocket(w, r, g.cfg, g.m)
	if err != nil {
		g.log.Warn("WebSocket 握手失败", "err", err, "remote", r.RemoteAddr)
		return
	}
	s := newSession(newSessionID(), ws, g.hub, g.cfg, g.log, g.m)
	if !g.hub.add(s) {
		_ = ws.fw.writeClose(closeGoingAway, "会话数已达上限")
		_ = ws.Close()
		return
	}
	g.log.Info("会话建立",
		"session", s.id,
		"remote", info.RemoteAddr,
		"origin", info.Origin,
		"ua", info.UserAgent,
		"protocol", info.Protocol,
	)
	s.Run(info)
}

// handleEvents 是 HTTP 版的「下游」：把补发缓冲里的事件以 NDJSON 形式吐出来。
//
// 参数：
//
//	since=0            只返回 seq 大于该值的事件
//	topics=a.*,b.#     只返回命中任一模式的事件（可省略）
//	limit=200          最多返回条数（上限 1000）
//
// 这个端点让「拉模式」的客户端（脚本、批处理、离线对账）也能复用同一份
// 事件流，而不必维护长连接。
func (g *gateway) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "只支持 GET", http.StatusMethodNotAllowed)
		return
	}
	if !authorizeRequest(r, g.cfg.Tokens) {
		http.Error(w, "缺少或无效的访问令牌", http.StatusUnauthorized)
		return
	}
	q := r.URL.Query()
	var since uint64
	if v := q.Get("since"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			http.Error(w, "since 必须是无符号整数", http.StatusBadRequest)
			return
		}
		since = n
	}
	limit := 200
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			http.Error(w, "limit 必须是正整数", http.StatusBadRequest)
			return
		}
		if n > 1000 {
			n = 1000
		}
		limit = n
	}
	var matcher *topicMatcher
	if v := q.Get("topics"); v != "" {
		matcher = newTopicMatcher()
		for _, t := range strings.Split(v, ",") {
			if strings.TrimSpace(t) == "" {
				continue
			}
			if _, err := matcher.Add(t); err != nil {
				http.Error(w, "topics 非法："+err.Error(), http.StatusBadRequest)
				return
			}
		}
	}

	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	written := 0
	for _, ev := range g.hub.replay.Since(since) {
		if matcher != nil && matcher.Len() > 0 && !matcher.MatchAny(ev.Topic) {
			continue
		}
		if written >= limit {
			break
		}
		if err := enc.Encode(ev); err != nil {
			return
		}
		written++
	}
}

// handleSSE 是 SSE 形态的下游：浏览器可以直接用 EventSource 消费。
//
// 与 /api/events 的区别在于它是「长连接 + 推送」：先补发 since 之后的历史
// 事件，然后挂起等待新事件；每 15 秒输出一行注释作为保活。
//
// 参数：
//
//	since=0            起始 seq（也支持 Last-Event-ID 头）
//	topics=a.*,b.#     主题过滤（可省略）
//	batch=200          单轮最多补发条数（上限 1000）
func (g *gateway) handleSSE(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "只支持 GET", http.StatusMethodNotAllowed)
		return
	}
	if !authorizeRequest(r, g.cfg.Tokens) {
		http.Error(w, "缺少或无效的访问令牌", http.StatusUnauthorized)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前 ResponseWriter 不支持流式输出", http.StatusInternalServerError)
		return
	}

	q := r.URL.Query()
	var since uint64
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			since = n
		}
	} else if v := q.Get("since"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			http.Error(w, "since 必须是无符号整数", http.StatusBadRequest)
			return
		}
		since = n
	}
	batch := 200
	if v := q.Get("batch"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			http.Error(w, "batch 必须是正整数", http.StatusBadRequest)
			return
		}
		if n > 1000 {
			n = 1000
		}
		batch = n
	}
	var matcher *topicMatcher
	if v := q.Get("topics"); v != "" {
		matcher = newTopicMatcher()
		for _, t := range strings.Split(v, ",") {
			if strings.TrimSpace(t) == "" {
				continue
			}
			if _, err := matcher.Add(t); err != nil {
				http.Error(w, "topics 非法："+err.Error(), http.StatusBadRequest)
				return
			}
		}
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	fmt.Fprintf(w, "retry: 3000\n: connected, since=%d\n\n", since)
	flusher.Flush()

	ctx := r.Context()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	poll := time.NewTicker(time.Second)
	defer poll.Stop()

	for {
		// 先把补发缓冲里的事件全部输出（分页，避免一次占用过多内存）。
		flushed := 0
		for {
			events := g.hub.replay.Since(since)
			if len(events) == 0 {
				break
			}
			for _, ev := range events {
				if ev.Seq <= since {
					continue
				}
				since = ev.Seq
				if matcher != nil && matcher.Len() > 0 && !matcher.MatchAny(ev.Topic) {
					continue
				}
				body, err := EncodeEvent(CodecJSON, ev)
				if err != nil {
					continue
				}
				fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, defaultString(ev.Type, "event"), body)
				flushed++
				if flushed >= batch {
					break
				}
			}
			flusher.Flush()
			if flushed >= batch {
				break
			}
			if len(events) < 200 {
				break
			}
		}

		wait := g.hub.waitChan()
		select {
		case <-ctx.Done():
			return
		case <-wait:
		case <-poll.C:
		case <-heartbeat.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

// publishRequest 是 /api/publish 的请求体。
type publishRequest struct {
	Topic  string            `json:"topic"`
	Type   string            `json:"type"`
	ID     string            `json:"id"`
	Source string            `json:"source"`
	Data   json.RawMessage   `json:"data"`
	Meta   map[string]string `json:"meta"`
	Events []Event           `json:"events"`
}

// handlePublish 提供 HTTP 注入事件的入口，便于脚本化测试。
func (g *gateway) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "只支持 POST", http.StatusMethodNotAllowed)
		return
	}
	if !g.cfg.AllowPublish {
		http.Error(w, "未开放 publish", http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(g.cfg.MaxPublishBytes)*8))
	if err != nil {
		http.Error(w, "读取请求体失败", http.StatusBadRequest)
		return
	}
	var req publishRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "请求体不是合法 JSON："+err.Error(), http.StatusBadRequest)
		return
	}
	var events []Event
	if len(req.Events) > 0 {
		events = req.Events
	} else {
		events = []Event{{
			Topic:  req.Topic,
			Type:   req.Type,
			ID:     req.ID,
			Source: defaultString(req.Source, "http"),
			Data:   req.Data,
			Meta:   req.Meta,
			Time:   time.Now(),
		}}
	}
	seqs := make([]uint64, 0, len(events))
	for _, e := range events {
		if seq := g.hub.Publish(e); seq > 0 {
			seqs = append(seqs, seq)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"ok":     len(seqs) > 0,
		"seqs":   seqs,
		"server": g.hub.currentSeq(),
	})
}

// healthResponse 是 /healthz 的响应体。
type healthResponse struct {
	Status    string                   `json:"status"`
	Version   string                   `json:"version"`
	UptimeSec int64                    `json:"uptimeSeconds"`
	Sessions  int                      `json:"sessions"`
	Patterns  int                      `json:"patterns"`
	ServerSeq uint64                   `json:"serverSeq"`
	Upstreams []upstreamHealthSnapshot `json:"upstreams"`
}

// handleHealth 返回健康状态。任一上游处于 backoff 时标记为 degraded。
func (g *gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	up := g.upstreams.Health()
	status := "ok"
	for _, u := range up {
		if u.State == "backoff" {
			status = "degraded"
		}
	}
	resp := healthResponse{
		Status:    status,
		Version:   programVersion,
		UptimeSec: int64(time.Since(g.startedAt).Seconds()),
		Sessions:  g.hub.sessionCount(),
		Patterns:  g.hub.patternCount(),
		ServerSeq: g.hub.currentSeq(),
		Upstreams: up,
	}
	code := http.StatusOK
	if status != "ok" {
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(resp)
}

// handleMetrics 输出 Prometheus 指标。
func (g *gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if err := g.m.Render(w); err != nil {
		g.log.Debug("渲染指标失败", "err", err)
	}
}

// handleDebugState 输出网关内部状态快照。
func (g *gateway) handleDebugState(w http.ResponseWriter, r *http.Request) {
	state := map[string]any{
		"stats":     g.hub.stats(),
		"upstreams": g.upstreams.Health(),
		"patterns":  g.hub.patternsSnapshot(),
		"addr":      g.Addr(),
		"path":      g.cfg.Path,
		"demo":      g.cfg.Demo,
	}
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(state)
}

// handleDebugSessions 输出全部会话。
func (g *gateway) handleDebugSessions(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(map[string]any{"sessions": g.hub.sessionsSnapshot()})
}

// handleIndex 返回一个极简的手工测试页面。
func (g *gateway) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	io.WriteString(w, indexHTML)
}

// newSessionID 生成 16 字节随机 ID 的十六进制编码。
func newSessionID() string {
	return fmt.Sprintf("%x", randomBytes(8))
}

// defaultString 返回 s 的默认值。
func defaultString(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}

// indexHTML 是内置调试页：用浏览器打开 http://127.0.0.1:8790/ 即可联调。
const indexHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>wsgateway-demo 调试台</title>
<style>
  :root { color-scheme: light dark; }
  body { font: 13px/1.5 ui-monospace, SFMono-Regular, Menlo, monospace; margin: 0; padding: 16px; }
  h1 { font-size: 15px; margin: 0 0 12px; }
  .row { display: flex; gap: 8px; align-items: center; margin-bottom: 10px; flex-wrap: wrap; }
  input, button { font: inherit; padding: 4px 8px; }
  input { min-width: 260px; }
  #log { border: 1px solid #8884; border-radius: 6px; padding: 8px; height: 60vh; overflow: auto; }
  .event { border-bottom: 1px dashed #8884; padding: 4px 0; }
  .meta { color: #888; }
  .err { color: #d33; }
</style>
</head>
<body>
<h1>wsgateway-demo 调试台</h1>
<div class="row">
  <input id="url" value="">
  <button id="connect">连接</button>
  <button id="stats">状态</button>
  <button id="clear">清屏</button>
</div>
<div class="row">
  <input id="topics" value="demo.#">
  <button id="sub">订阅</button>
  <button id="unsub">退订</button>
</div>
<div class="row">
  <input id="pubtopic" value="demo.manual">
  <input id="pubdata" value='{"hello":"world"}'>
  <button id="pub">发布</button>
</div>
<div id="log"></div>
<script>
(function () {
  const $ = (id) => document.getElementById(id);
  const log = $('log');
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  $('url').value = proto + '://' + location.host + '/ws';
  let ws = null;

  function append(kind, text) {
    const div = document.createElement('div');
    div.className = 'event';
    const t = new Date().toLocaleTimeString();
    div.innerHTML = '<span class="meta">' + t + '</span> ' +
      '<span class="' + (kind === 'err' ? 'err' : '') + '">' + text + '</span>';
    log.prepend(div);
    while (log.childElementCount > 500) log.lastElementChild.remove();
  }

  function send(obj) {
    if (!ws || ws.readyState !== 1) { append('err', '未连接'); return; }
    ws.send(JSON.stringify(obj));
    append('out', JSON.stringify(obj));
  }

  $('connect').onclick = function () {
    if (ws) { ws.close(); ws = null; }
    ws = new WebSocket($('url').value);
    ws.onopen = () => append('info', '已连接');
    ws.onclose = (e) => append('info', '已关闭 code=' + e.code + ' reason=' + e.reason);
    ws.onerror = () => append('err', '连接错误');
    ws.onmessage = (e) => {
      let m;
      try { m = JSON.parse(e.data); } catch (_) { append('in', e.data); return; }
      if (m.op === 'event') {
        append('in', '[' + m.topic + '] seq=' + m.seq + ' ' + JSON.stringify(m.data));
      } else {
        append('in', JSON.stringify(m));
      }
    };
  };
  $('sub').onclick = () => send({ op: 'subscribe', topics: $('topics').value.split(','), lastSeq: 0 });
  $('unsub').onclick = () => send({ op: 'unsubscribe', topics: $('topics').value.split(',') });
  $('pub').onclick = () => {
    let data;
    try { data = JSON.parse($('pubdata').value); } catch (e) { append('err', 'data 不是 JSON'); return; }
    send({ op: 'publish', topic: $('pubtopic').value, data: data });
  };
  $('stats').onclick = () => send({ op: 'stats' });
  $('clear').onclick = () => { log.innerHTML = ''; };
})();
</script>
</body>
</html>
`

// ============================================================================
// 第 20 节：演示上游（SSE + 长轮询）
// ============================================================================

// demoItem 是演示流里的一条事件。
type demoItem struct {
	Seq   uint64          `json:"seq"`
	Topic string          `json:"topic"`
	Type  string          `json:"type"`
	TS    time.Time       `json:"time"`
	Data  json.RawMessage `json:"data"`
}

// demoService 同时提供 SSE 与长轮询两种上游形态，便于端到端演示。
type demoService struct {
	log   *slog.Logger
	mu    sync.Mutex
	cond  *sync.Cond
	items []demoItem
	next  uint64
	max   int
	start sync.Once
}

func newDemoService(log *slog.Logger) *demoService {
	d := &demoService{log: log, max: 4096}
	d.cond = sync.NewCond(&d.mu)
	return d
}

// ensureStarted 启动事件生成器（只启动一次）。
func (d *demoService) ensureStarted() {
	d.start.Do(func() {
		go d.generate()
	})
}

// generate 每 500ms 生成一条事件，偶尔生成带敏感字段的告警，用于演示脱敏。
func (d *demoService) generate() {
	topics := []string{"demo.sse.tick", "demo.poll.tick", "demo.metrics"}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	i := 0
	for range ticker.C {
		i++
		topic := topics[i%len(topics)]
		typ := "event"
		var data map[string]any
		switch {
		case i%17 == 0:
			typ = "warning"
			data = map[string]any{
				"level":    "warn",
				"message":  "演示告警：上游延迟升高",
				"password": "demo-plaintext-value",
				"token":    "demo-token-value",
			}
		case topic == "demo.metrics":
			data = map[string]any{
				"cpu":    0.3 + float64(i%10)/100,
				"memory": 512 + i%64,
				"host":   "demo-1",
			}
		default:
			data = map[string]any{
				"n":     i,
				"topic": topic,
				"note":  "来自内置演示上游",
			}
		}
		raw, _ := json.Marshal(data)
		d.append(demoItem{Topic: topic, Type: typ, Data: raw})
	}
}

// append 追加一条事件并唤醒等待的长轮询请求。
func (d *demoService) append(it demoItem) {
	d.mu.Lock()
	d.next++
	it.Seq = d.next
	if it.TS.IsZero() {
		it.TS = time.Now()
	}
	d.items = append(d.items, it)
	if len(d.items) > d.max {
		// 环形裁剪：保留最近 max 条。
		d.items = append([]demoItem(nil), d.items[len(d.items)-d.max:]...)
	}
	d.cond.Broadcast()
	d.mu.Unlock()
}

// since 返回 seq 大于 after 的条目。
func (d *demoService) since(after uint64, limit int) []demoItem {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []demoItem
	for _, it := range d.items {
		if it.Seq <= after {
			continue
		}
		out = append(out, it)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

// handleSSE 输出 text/event-stream。支持 Last-Event-ID 续传。
func (d *demoService) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前 ResponseWriter 不支持流式输出", http.StatusInternalServerError)
		return
	}
	d.ensureStarted()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	var after uint64
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			after = n
		}
	} else if v := r.URL.Query().Get("cursor"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			after = n
		}
	}
	// 首次连接从最新位置开始，避免把历史全量刷给客户端。
	if after == 0 {
		if _, maxSeq := d.bounds(); maxSeq > 0 {
			after = maxSeq
		}
	}

	ctx := r.Context()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	keepalive := time.NewTicker(10 * time.Second)
	defer keepalive.Stop()

	fmt.Fprintf(w, ": demo sse stream, from seq %d\n\n", after)
	flusher.Flush()

	send := func(items []demoItem) bool {
		for _, it := range items {
			body, err := json.Marshal(map[string]any{
				"topic": it.Topic,
				"type":  it.Type,
				"id":    strconv.FormatUint(it.Seq, 10),
				"data":  json.RawMessage(it.Data),
			})
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", it.Seq, it.Type, body)
			after = it.Seq
		}
		flusher.Flush()
		return true
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-keepalive.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case <-ticker.C:
			if items := d.since(after, 64); len(items) > 0 {
				if !send(items) {
					return
				}
			}
		}
	}
}

// bounds 返回演示流的最小/最大 seq。
func (d *demoService) bounds() (min, max uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.items) == 0 {
		return 0, d.next
	}
	return d.items[0].Seq, d.next
}

// handlePoll 是标准的长轮询端点：
//
//	GET /demo/poll?cursor=<seq>&limit=<n>&wait=<seconds>
//
// 有新数据立即返回；没有则挂起等待（默认最多 20 秒），超时返回 204。
func (d *demoService) handlePoll(w http.ResponseWriter, r *http.Request) {
	d.ensureStarted()
	var cursor uint64
	if v := r.URL.Query().Get("cursor"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			cursor = n
		} else {
			http.Error(w, "cursor 非法", http.StatusBadRequest)
			return
		}
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	wait := 20 * time.Second
	if v := r.URL.Query().Get("wait"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 && secs <= 60 {
			wait = time.Duration(secs) * time.Second
		}
	}

	ctx := r.Context()
	deadline := time.Now().Add(wait)
	for {
		if items := d.since(cursor, limit); len(items) > 0 {
			_, nextMax := d.bounds()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"cursor":  items[len(items)-1].Seq,
				"hasMore": items[len(items)-1].Seq < nextMax,
				"items":   items,
			})
			return
		}
		if wait == 0 || time.Now().After(deadline) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// handlePublish 允许手工向演示流追加一条事件。
func (d *demoService) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "只支持 POST", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Topic string          `json:"topic"`
		Type  string          `json:"type"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "请求体非法", http.StatusBadRequest)
		return
	}
	if req.Topic == "" {
		req.Topic = "demo.manual"
	}
	if req.Type == "" {
		req.Type = "event"
	}
	if len(req.Data) == 0 {
		req.Data = json.RawMessage(`{"source":"manual"}`)
	}
	d.ensureStarted()
	d.append(demoItem{Topic: req.Topic, Type: req.Type, Data: req.Data})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

// installDemoUpstreams 把监听地址回填进配置文件，注册两个指向自身的上游。
//
// 这样可以真实地走「HTTP 出站 -> SSE/长轮询解析 -> 中枢 -> WebSocket 下行」
// 的完整链路，而不是在进程内直接调用。
func (g *gateway) installDemoUpstreams() {
	base := "http://" + g.Addr()
	g.cfg.Upstreams = append(g.cfg.Upstreams,
		UpstreamSpec{
			Name:    "demo-sse",
			Kind:    UpstreamSSE,
			URL:     base + "/demo/sse",
			Headers: map[string]string{"X-Demo": "sse"},
		},
		UpstreamSpec{
			Name:         "demo-poll",
			Kind:         UpstreamLongPoll,
			URL:          base + "/demo/poll",
			PollInterval: 100 * time.Millisecond,
			CursorParam:  "cursor",
			CursorField:  "cursor",
			ItemsField:   "items",
			MaxBatch:     100,
		},
	)
	g.log.Info("已注册演示上游", "base", base)
}

// ============================================================================
// 第 21 节：启动与命令行
// ============================================================================

// stringList 是支持重复出现的字符串 flag。
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ";") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "错误：", err)
		os.Exit(1)
	}
}

// run 是 main 的可测试入口。
func run(args []string, stdout, stderr io.Writer) error {
	cfg := DefaultConfig()
	var (
		level         string
		origins       string
		upstreams     stringList
		tokens        stringList
		upstreamsFile string
		selftest      bool
	)
	fs := flag.NewFlagSet(programName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.Addr, "addr", cfg.Addr, "监听地址，如 :8790 或 127.0.0.1:0")
	fs.StringVar(&cfg.Path, "path", cfg.Path, "WebSocket 升级路径")
	fs.BoolVar(&cfg.Demo, "demo", false, "启动内置 SSE/长轮询演示上游")
	fs.StringVar(&level, "log-level", "info", "日志级别：debug|info|warn|error")
	fs.StringVar(&origins, "origins", "", "允许的 Origin，逗号分隔；留空不校验")
	fs.BoolVar(&cfg.AllowPublish, "allow-publish", cfg.AllowPublish, "允许 HTTP/WS 上行发布事件")
	fs.IntVar(&cfg.ReplaySize, "replay-size", cfg.ReplaySize, "断线补发缓冲条数，0 表示关闭")
	fs.DurationVar(&cfg.Heartbeat, "heartbeat", cfg.Heartbeat, "心跳间隔")
	fs.DurationVar(&cfg.IdleTimeout, "idle-timeout", cfg.IdleTimeout, "空闲超时")
	fs.BoolVar(&cfg.EnableMetrics, "metrics", cfg.EnableMetrics, "暴露 /metrics")
	fs.BoolVar(&cfg.EnableDebugAPI, "debug-api", cfg.EnableDebugAPI, "暴露 /debug/* 接口")
	fs.Var(&upstreams, "upstream", "上游定义：name=demo,kind=sse|longpoll|ws,url=http://...,topic=...,prefix=...")
	fs.StringVar(&upstreamsFile, "upstreams-file", "", "上游清单 JSON 文件，格式见 fileUpstreamSpec 注释")
	fs.Var(&tokens, "token", "下游访问令牌，可重复；一旦设置，握手必须携带 Bearer 令牌")
	fs.BoolVar(&selftest, "selftest", false, "只运行内置自检后退出")
	fs.Usage = func() {
		fmt.Fprintf(stderr, "%s %s —— WebSocket ⇄ SSE / 长轮询 协议转换网关\n\n", programName, programVersion)
		fmt.Fprintf(stderr, "用法：%s [flags]\n\n", programName)
		fs.PrintDefaults()
		fmt.Fprintf(stderr, "\n示例：\n  %s -demo\n  %s -upstream 'name=b,kind=sse,url=http://127.0.0.1:9000/events,prefix=build'\n", programName, programName)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if selftest {
		return runSelfTests(stdout)
	}

	lv, err := parseLogLevel(level)
	if err != nil {
		return err
	}
	cfg.LogLevel = lv
	if origins != "" {
		for _, o := range strings.Split(origins, ",") {
			if o = strings.TrimSpace(o); o != "" {
				cfg.AllowedOrigins = append(cfg.AllowedOrigins, o)
			}
		}
	}
	cfg.Tokens = append(cfg.Tokens, tokens...)
	if upstreamsFile != "" {
		specs, err := loadUpstreamsFile(upstreamsFile)
		if err != nil {
			return err
		}
		cfg.Upstreams = append(cfg.Upstreams, specs...)
	}
	for _, raw := range upstreams {
		spec, err := parseUpstreamSpec(raw)
		if err != nil {
			return fmt.Errorf("解析 -upstream %q 失败：%w", raw, err)
		}
		cfg.Upstreams = append(cfg.Upstreams, spec)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	log := newLogger(cfg.LogLevel, stderr)
	g, err := newGateway(cfg, log)
	if err != nil {
		return err
	}
	if err := g.Listen(); err != nil {
		return fmt.Errorf("监听 %s 失败：%w", cfg.Addr, err)
	}

	scheme := "ws"
	fmt.Fprintf(stdout, "%s %s 已启动\n", programName, programVersion)
	fmt.Fprintf(stdout, "  WebSocket : %s://%s%s\n", scheme, g.Addr(), cfg.Path)
	fmt.Fprintf(stdout, "  调试页面  : http://%s/\n", g.Addr())
	if cfg.EnableMetrics {
		fmt.Fprintf(stdout, "  指标      : http://%s/metrics\n", g.Addr())
	}
	fmt.Fprintf(stdout, "  示例客户端:\n")
	fmt.Fprintf(stdout, "    go run ./wsgateway_demo.go -selftest   # 跑自检\n")
	fmt.Fprintf(stdout, "    curl -s -XPOST http://%s/api/publish -d '{\"topic\":\"demo.manual\",\"data\":{\"a\":1}}'\n", g.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	// SIGTERM 在 Unix 上通过独立 channel 处理，避免非 Unix 平台编译问题。
	termCh := make(chan os.Signal, 1)
	notifyTerm(termCh)
	go func() {
		select {
		case <-ctx.Done():
		case <-termCh:
			stop()
		}
	}()

	errCh := make(chan error, 1)
	go func() { errCh <- g.Serve(ctx) }()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = g.Shutdown(shCtx)
	select {
	case err := <-errCh:
		return err
	case <-time.After(2 * time.Second):
		return nil
	}
}

// parseLogLevel 把字符串转成 slog 级别。
func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("未知日志级别：%q", s)
	}
}

// parseUpstreamSpec 解析 -upstream 参数。
//
// 语法：key=value,key=value,...，其中 key 支持：
//
//	name, kind, url, topic, prefix, interval, batch, cursor-param,
//	cursor-field, items-field, disabled, header.<Name>
func parseUpstreamSpec(raw string) (UpstreamSpec, error) {
	var spec UpstreamSpec
	for _, part := range splitTopLevel(raw, ',') {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return spec, fmt.Errorf("片段 %q 不是 key=value", part)
		}
		key := strings.ToLower(strings.TrimSpace(kv[0]))
		val := strings.TrimSpace(kv[1])
		if strings.HasPrefix(key, "header.") {
			if spec.Headers == nil {
				spec.Headers = make(map[string]string)
			}
			spec.Headers[strings.TrimPrefix(kv[0], "header.")] = val
			continue
		}
		switch key {
		case "name":
			spec.Name = val
		case "kind":
			spec.Kind = UpstreamKind(strings.ToLower(val))
		case "url":
			spec.URL = val
		case "topic":
			spec.Topic = normalizeTopic(val)
		case "prefix":
			spec.TopicPrefix = normalizeTopic(val)
		case "interval":
			d, err := time.ParseDuration(val)
			if err != nil {
				return spec, fmt.Errorf("interval 非法：%w", err)
			}
			spec.PollInterval = d
		case "batch":
			n, err := strconv.Atoi(val)
			if err != nil {
				return spec, fmt.Errorf("batch 非法：%w", err)
			}
			spec.MaxBatch = n
		case "cursor-param":
			spec.CursorParam = val
		case "cursor-field":
			spec.CursorField = val
		case "items-field":
			spec.ItemsField = val
		case "disabled":
			spec.Disabled = val == "1" || strings.EqualFold(val, "true")
		default:
			return spec, fmt.Errorf("未知字段 %q", key)
		}
	}
	if spec.Kind == "" {
		spec.Kind = UpstreamSSE
	}
	if spec.Name == "" {
		return spec, errors.New("缺少 name")
	}
	return spec, nil
}

// fileUpstreamSpec 是「上游清单文件」里的单个条目。
//
// 相比一长串 -upstream 参数，清单文件更适合有十几个上游的部署场景：
//
//	[
//	  {"name":"build","kind":"sse","url":"http://127.0.0.1:9000/events",
//	   "prefix":"build","headers":{"X-Tenant":"acme"}},
//	  {"name":"alerts","kind":"longpoll","url":"http://127.0.0.1:9000/poll",
//	   "interval":"1s","batch":100,"cursorField":"next","itemsField":"data"}
//	]
type fileUpstreamSpec struct {
	Name        string            `json:"name"`
	Kind        string            `json:"kind"`
	URL         string            `json:"url"`
	Topic       string            `json:"topic"`
	Prefix      string            `json:"prefix"`
	Interval    string            `json:"interval"`
	Batch       int               `json:"batch"`
	CursorParam string            `json:"cursorParam"`
	CursorField string            `json:"cursorField"`
	ItemsField  string            `json:"itemsField"`
	Headers     map[string]string `json:"headers"`
	Disabled    bool              `json:"disabled"`
}

// loadUpstreamsFile 读取并校验上游清单文件。
func loadUpstreamsFile(path string) ([]UpstreamSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取上游清单失败：%w", err)
	}
	var fileSpecs []fileUpstreamSpec
	if err := json.Unmarshal(raw, &fileSpecs); err != nil {
		return nil, fmt.Errorf("解析上游清单失败：%w", err)
	}
	out := make([]UpstreamSpec, 0, len(fileSpecs))
	for i, fs := range fileSpecs {
		kind := UpstreamKind(strings.ToLower(strings.TrimSpace(fs.Kind)))
		if kind == "" {
			kind = UpstreamSSE
		}
		switch kind {
		case UpstreamSSE, UpstreamLongPoll, UpstreamWS, UpstreamStatic:
		default:
			return nil, fmt.Errorf("第 %d 个上游的 kind 非法：%q", i, fs.Kind)
		}
		spec := UpstreamSpec{
			Name:        strings.TrimSpace(fs.Name),
			Kind:        kind,
			URL:         strings.TrimSpace(fs.URL),
			Topic:       normalizeTopic(fs.Topic),
			TopicPrefix: normalizeTopic(fs.Prefix),
			MaxBatch:    fs.Batch,
			CursorParam: fs.CursorParam,
			CursorField: fs.CursorField,
			ItemsField:  fs.ItemsField,
			Headers:     fs.Headers,
			Disabled:    fs.Disabled,
		}
		if spec.Name == "" {
			return nil, fmt.Errorf("第 %d 个上游缺少 name", i)
		}
		if fs.Interval != "" {
			d, err := time.ParseDuration(fs.Interval)
			if err != nil {
				return nil, fmt.Errorf("上游 %q 的 interval 非法：%w", spec.Name, err)
			}
			spec.PollInterval = d
		}
		out = append(out, spec)
	}
	return out, nil
}

// splitTopLevel 按 sep 切分，但忽略花括号内的分隔符（便于 header 值里带逗号）。
func splitTopLevel(s string, sep byte) []string {
	var (
		out   []string
		cur   strings.Builder
		depth int
	)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '{', '[', '(':
			depth++
		case '}', ']', ')':
			if depth > 0 {
				depth--
			}
		}
		if c == sep && depth == 0 {
			out = append(out, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	out = append(out, cur.String())
	return out
}

// notifyTerm 注册 SIGTERM（Unix）/ 空实现（其他平台）。
func notifyTerm(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGTERM)
}

// ============================================================================
// 第 22 节：内置自检
// ============================================================================
//
// 这些用例不依赖 testing 包，因为整个程序被刻意做成单文件示例：
// 用 `go run ./wsgateway_demo.go -selftest` 就能在任意环境验证协议实现。
// 如果需要接入 CI，把它们改写成 *_test.go 即可（函数签名已经按此设计）。

type selfTestCase struct {
	name string
	fn   func() error
}

// runSelfTests 依次运行全部自检并输出结果。
func runSelfTests(out io.Writer) error {
	cases := []selfTestCase{
		{"accept-key", testAcceptKey},
		{"mask-symmetry", testMaskSymmetry},
		{"frame-text-roundtrip", testFrameTextRoundtrip},
		{"frame-length-boundaries", testFrameLengthBoundaries},
		{"frame-message-fragmentation", testFrameMessageFragmentation},
		{"frame-control-rules", testFrameControlRules},
		{"frame-rejects-unmasked-client", testFrameRejectsUnmasked},
		{"close-code-validity", testCloseCodeValidity},
		{"close-frame-roundtrip", testCloseFrameRoundtrip},
		{"frame-protocol-edge-cases", testFrameProtocolEdgeCases},
		{"sse-parser-basic", testSSEParserBasic},
		{"sse-parser-crlf-and-bom", testSSEParserCRLFAndBOM},
		{"sse-parser-eof-tail", testSSEParserEOFTail},
		{"topic-matcher", testTopicMatcher},
		{"topic-validation", testTopicValidation},
		{"replay-buffer", testReplayBuffer},
		{"replay-buffer-disabled", testReplayBufferDisabled},
		{"event-codec", testEventCodec},
		{"transform-redact", testTransformRedact},
		{"transform-filter-and-rewrite", testTransformFilterAndRewrite},
		{"transform-dedupe", testTransformDedupe},
		{"transform-rate-limit", testTransformRateLimit},
		{"transform-type-map", testTransformTypeMap},
		{"longpoll-item-mapping", testLongPollItemMapping},
		{"longpoll-http-parsing", testLongPollHTTPParsing},
		{"parse-cursor", testParseCursor},
		{"backoff-bounds", testBackoffBounds},
		{"parse-upstream-spec", testParseUpstreamSpec},
		{"load-upstreams-file", testLoadUpstreamsFile},
		{"split-top-level", testSplitTopLevel},
		{"parse-log-level", testParseLogLevel},
		{"origin-and-subprotocol", testOriginAndSubprotocol},
		{"demo-stream", testDemoStream},
		{"msg-limiter", testMsgLimiter},
		{"ws-upstream-bridge", testWSUpstreamBridge},
		{"auth-and-http-events", testAuthAndHTTPEvents},
		{"sse-downstream", testSSEDownstream},
		{"authorize-request", testAuthorizeRequest},
		{"e2e-websocket-gateway", testEndToEnd},
		{"e2e-demo-upstreams", testEndToEndWithDemo},
		{"config-validation", testConfigValidation},
	}

	var failed int
	start := time.Now()
	for _, tc := range cases {
		err := tc.fn()
		if err != nil {
			failed++
			fmt.Fprintf(out, "FAIL  %-34s %v\n", tc.name, err)
			continue
		}
		fmt.Fprintf(out, "ok    %s\n", tc.name)
	}
	total := time.Since(start).Round(time.Millisecond)
	fmt.Fprintf(out, "\n%d/%d 通过，用时 %s\n", len(cases)-failed, len(cases), total)
	if failed > 0 {
		return fmt.Errorf("自检失败：%d 个用例未通过", failed)
	}
	return nil
}

// checkf 是极简断言。
func checkf(cond bool, format string, args ...any) error {
	if cond {
		return nil
	}
	return fmt.Errorf(format, args...)
}

func testLogger() *slog.Logger { return newLogger(slog.LevelError, io.Discard) }

// --- 握手 -------------------------------------------------------------------

func testAcceptKey() error {
	// RFC 6455 §1.3 给出的标准示例。
	got := computeAcceptKey("dGhlIHNhbXBsZSBub25jZQ==")
	want := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
	return checkf(got == want, "accept key 不匹配：got=%q want=%q", got, want)
}

func testMaskSymmetry() error {
	data := []byte("The quick brown fox jumps over the lazy dog")
	orig := append([]byte(nil), data...)
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	maskBytes(data, key)
	if bytes.Equal(data, orig) {
		return errors.New("掩码后数据未变化")
	}
	maskBytes(data, key)
	return checkf(bytes.Equal(data, orig), "两次掩码应还原原始数据")
}

// --- 帧层 -------------------------------------------------------------------

func testFrameTextRoundtrip() error {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()

	errc := make(chan error, 1)
	go func() {
		fw := newFrameWriter(a, nil, 2*time.Second, true, nil)
		errc <- fw.writeText([]byte("hello ws"), 0)
	}()

	br := bufio.NewReader(b)
	h, err := readFrameHeader(br, true, 1<<20)
	if err != nil {
		a.Close()
		return err
	}
	if err := checkf(h.opcode == opText, "opcode=%d", h.opcode); err != nil {
		return err
	}
	if err := checkf(h.fin && h.masked, "fin=%v masked=%v", h.fin, h.masked); err != nil {
		return err
	}
	payload, err := readFramePayload(br, h)
	if err != nil {
		return err
	}
	if err := <-errc; err != nil {
		return err
	}
	return checkf(string(payload) == "hello ws", "payload=%q", payload)
}

func testFrameLengthBoundaries() error {
	sizes := []int{0, 1, 125, 126, 65535, 65536, 200000}
	for _, masked := range []bool{false, true} {
		for _, n := range sizes {
			a, b := net.Pipe()
			data := bytes.Repeat([]byte("x"), n)
			go func(m bool) {
				fw := newFrameWriter(a, nil, 5*time.Second, m, nil)
				_ = fw.writeBinary(data, 0)
				_ = a.Close()
			}(masked)
			br := bufio.NewReader(b)
			h, err := readFrameHeader(br, masked, 1<<20)
			if err != nil {
				b.Close()
				a.Close()
				return fmt.Errorf("size=%d masked=%v: %w", n, masked, err)
			}
			if h.length != int64(n) {
				b.Close()
				a.Close()
				return fmt.Errorf("size=%d 读到的长度=%d", n, h.length)
			}
			payload, err := readFramePayload(br, h)
			b.Close()
			if err != nil {
				return err
			}
			if len(payload) != n {
				return fmt.Errorf("size=%d 负载长度=%d", n, len(payload))
			}
			if !bytes.Equal(payload, data) {
				return fmt.Errorf("size=%d 负载内容不一致", n)
			}
		}
	}
	return nil
}

func testFrameMessageFragmentation() error {
	data := bytes.Repeat([]byte("abcdefgh"), 20000) // 160000 字节
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()

	go func() {
		fw := newFrameWriter(a, nil, 5*time.Second, true, nil)
		_ = fw.writeMessage(opBinary, data, 65536)
	}()

	br := bufio.NewReader(b)
	fwB := newFrameWriter(b, nil, 5*time.Second, false, nil)
	conn := newWSConn(b, br, fwB, 1<<20, 4<<20, nil)
	opcode, payload, err := conn.ReadMessage()
	if err != nil {
		a.Close()
		return err
	}
	if opcode != opBinary {
		return fmt.Errorf("opcode=%d", opcode)
	}
	if !bytes.Equal(payload, data) {
		return fmt.Errorf("重组后的消息不一致：len=%d/%d", len(payload), len(data))
	}
	return nil
}

func testFrameControlRules() error {
	build := func(b0 byte, payload []byte) []byte {
		raw := []byte{b0, 0x80 | byte(len(payload)), 1, 2, 3, 4}
		return append(raw, payload...)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{"fragmented-ping", build(0x09, []byte("hi"))},     // FIN=0
		{"oversized-ping", build(0x89, make([]byte, 126))}, // 超过 125
	}
	for _, c := range cases {
		// 由于 len(payload) 可能 >125，第二字节需要用扩展长度，这里单独构造。
		raw := c.raw
		if len(raw) > 2 && c.name == "oversized-ping" {
			raw = []byte{0x89, 0x80 | 126, 0x00, 0x7E, 1, 2, 3, 4}
			raw = append(raw, make([]byte, 126)...)
		}
		_, err := readFrameHeader(bufio.NewReader(bytes.NewReader(raw)), true, 1<<20)
		ce, ok := IsCloseError(err)
		if !ok {
			return fmt.Errorf("%s: 期望 CloseError，实际 %v", c.name, err)
		}
		if ce.Code != closeProtocolError {
			return fmt.Errorf("%s: 关闭码=%d，期望 %d", c.name, ce.Code, closeProtocolError)
		}
	}
	return nil
}

func testFrameRejectsUnmasked() error {
	raw := []byte{0x81, 0x03, 'a', 'b', 'c'}
	_, err := readFrameHeader(bufio.NewReader(bytes.NewReader(raw)), true, 1<<20)
	ce, ok := IsCloseError(err)
	if !ok {
		return fmt.Errorf("期望 CloseError，实际 %v", err)
	}
	return checkf(ce.Code == closeProtocolError, "关闭码=%d", ce.Code)
}

func testCloseCodeValidity() error {
	valid := []int{1000, 1001, 1002, 1003, 1007, 1011, 3000, 4001, 4999}
	invalid := []int{0, 999, 1004, 1005, 1006, 1015, 2999, 5001}
	for _, c := range valid {
		if err := checkf(closeCodeValid(c), "%d 应当合法", c); err != nil {
			return err
		}
	}
	for _, c := range invalid {
		if err := checkf(!closeCodeValid(c), "%d 应当非法", c); err != nil {
			return err
		}
	}
	return nil
}

func testCloseFrameRoundtrip() error {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	go func() {
		fw := newFrameWriter(a, nil, 2*time.Second, true, nil)
		_ = fw.writeClose(closeAuthRequired, "need token")
	}()
	br := bufio.NewReader(b)
	h, err := readFrameHeader(br, true, 1<<20)
	if err != nil {
		a.Close()
		return err
	}
	if h.opcode != opClose {
		return fmt.Errorf("opcode=%d", h.opcode)
	}
	payload, err := readFramePayload(br, h)
	if err != nil {
		return err
	}
	if len(payload) < 2 {
		return fmt.Errorf("关闭帧负载过短：%d", len(payload))
	}
	code := int(binary.BigEndian.Uint16(payload[:2]))
	if code != closeAuthRequired {
		return fmt.Errorf("关闭码=%d", code)
	}
	return checkf(string(payload[2:]) == "need token", "原因=%q", payload[2:])
}

// --- SSE --------------------------------------------------------------------

// memConn 是测试用的内存 net.Conn：读来自预置字节，写进缓冲区。
type memConn struct {
	r *bytes.Reader
	w bytes.Buffer
}

type memAddr struct{}

func (memAddr) Network() string { return "mem" }
func (memAddr) String() string  { return "mem" }

func newMemConn(raw []byte) *memConn { return &memConn{r: bytes.NewReader(raw)} }

func (m *memConn) Read(p []byte) (int, error)       { return m.r.Read(p) }
func (m *memConn) Write(p []byte) (int, error)      { return m.w.Write(p) }
func (m *memConn) Close() error                     { return nil }
func (m *memConn) LocalAddr() net.Addr              { return memAddr{} }
func (m *memConn) RemoteAddr() net.Addr             { return memAddr{} }
func (m *memConn) SetDeadline(time.Time) error      { return nil }
func (m *memConn) SetReadDeadline(time.Time) error  { return nil }
func (m *memConn) SetWriteDeadline(time.Time) error { return nil }

// newMemWSConn 用一段预置的入站字节构造服务端视角的 wsConn。
func newMemWSConn(raw []byte, maxFrame, maxMsg int64) (*wsConn, *memConn) {
	mc := newMemConn(raw)
	fw := newFrameWriter(mc, nil, 0, false, nil)
	return newWSConn(mc, bufio.NewReader(mc), fw, maxFrame, maxMsg, newMetrics()), mc
}

// maskedFrame 构造一个带掩码的客户端帧。
func maskedFrame(fin bool, opcode byte, payload []byte) []byte {
	b0 := opcode
	if fin {
		b0 |= 0x80
	}
	out := []byte{b0}
	switch n := len(payload); {
	case n < 126:
		out = append(out, 0x80|byte(n))
	case n <= 0xFFFF:
		out = append(out, 0x80|126, byte(n>>8), byte(n))
	default:
		out = append(out, 0x80|127, 0, 0, 0, 0, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	key := [4]byte{9, 8, 7, 6}
	out = append(out, key[:]...)
	body := append([]byte(nil), payload...)
	maskBytes(body, key)
	return append(out, body...)
}

func testFrameProtocolEdgeCases() error {
	// 1) 没有起始帧的 continuation。
	conn, _ := newMemWSConn(maskedFrame(true, opContinuation, []byte("x")), 1<<20, 1<<20)
	if _, _, err := conn.ReadMessage(); err == nil {
		return errors.New("孤立的 continuation 应当报错")
	} else if ce, ok := IsCloseError(err); !ok || ce.Code != closeProtocolError {
		return fmt.Errorf("孤立 continuation 错误=%v", err)
	}

	// 2) 分片后的总长超过 maxMsg。
	raw := append(maskedFrame(false, opText, []byte("1234")), maskedFrame(true, opContinuation, []byte("5"))...)
	conn, _ = newMemWSConn(raw, 1<<20, 4)
	if _, _, err := conn.ReadMessage(); err == nil {
		return errors.New("超过 maxMsg 应当报错")
	} else if ce, ok := IsCloseError(err); !ok || ce.Code != closeMessageTooBig {
		return fmt.Errorf("超过 maxMsg 错误=%v", err)
	}

	// 3) 非法关闭码（1005 不允许上线）。
	body := []byte{0x03, 0xED} // 1005
	conn, _ = newMemWSConn(maskedFrame(true, opClose, body), 1<<20, 1<<20)
	_, _, err := conn.ReadMessage()
	ce, ok := IsCloseError(err)
	if !ok {
		return fmt.Errorf("非法关闭码错误=%v", err)
	}
	if ce.Code != closeProtocolError {
		return fmt.Errorf("非法关闭码被规范化为 %d", ce.Code)
	}

	// 4) ping 应被自动回应 pong，且文本帧照常返回。
	raw = append(maskedFrame(true, opPing, []byte("abc")), maskedFrame(true, opText, []byte("hi"))...)
	conn, mc := newMemWSConn(raw, 1<<20, 1<<20)
	opcode, payload, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	if opcode != opText || string(payload) != "hi" {
		return fmt.Errorf("期望文本帧，实际 opcode=%d payload=%q", opcode, payload)
	}
	out := mc.w.Bytes()
	if len(out) < 2 || out[0] != 0x8A {
		return fmt.Errorf("没有写出 pong 帧：%v", out)
	}
	if string(out[2:]) != "abc" {
		return fmt.Errorf("pong 负载=%q", out[2:])
	}

	// 5) 空关闭帧（无关闭码）应被接受，并按 1005 归一。
	conn, _ = newMemWSConn(maskedFrame(true, opClose, nil), 1<<20, 1<<20)
	if _, _, err := conn.ReadMessage(); err == nil {
		return errors.New("关闭帧应当返回错误")
	} else if ce, ok := IsCloseError(err); !ok || ce.Code != closeNoStatus {
		return fmt.Errorf("空关闭帧错误=%v", err)
	}
	return nil
}

func testSSEParserBasic() error {
	stream := ": 注释行\n\n" +
		"data: hello\n" +
		"data: world\n\n" +
		"id: 42\n" +
		"event: tick\n" +
		"retry: 1500\n" +
		`data: {"a":1}` + "\n\n" +
		"unknown: field\n" +
		"data: tail\n"
	p := newSSEParser(strings.NewReader(stream))

	ev1, err := p.Next()
	if err != nil {
		return err
	}
	if err := checkf(ev1.Data == "hello\nworld", "多行 data 拼接结果=%q", ev1.Data); err != nil {
		return err
	}
	if ev1.ID != "" || ev1.Type != "" {
		return fmt.Errorf("首事件不应带 id/type：%+v", ev1)
	}

	ev2, err := p.Next()
	if err != nil {
		return err
	}
	if ev2.ID != "42" || ev2.Type != "tick" || ev2.Data != `{"a":1}` {
		return fmt.Errorf("第二个事件不符：%+v", ev2)
	}
	if ev2.Retry != 1500*time.Millisecond {
		return fmt.Errorf("retry=%s", ev2.Retry)
	}

	ev3, err := p.Next()
	if err != nil {
		return err
	}
	if ev3.Data != "tail" {
		return fmt.Errorf("第三个事件=%+v", ev3)
	}
	if ev3.ID != "42" {
		return fmt.Errorf("id 应跨事件保留：%q", ev3.ID)
	}

	if _, err := p.Next(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("末尾应返回 io.EOF，实际 %v", err)
	}
	return nil
}

func testSSEParserCRLFAndBOM() error {
	stream := "\ufeffdata: one\r\n\r\n: keepalive\r\n\r\ndata: two\r\n"
	p := newSSEParser(strings.NewReader(stream))
	ev, err := p.Next()
	if err != nil {
		return err
	}
	if err := checkf(ev.Data == "one", "BOM 未正确剥离：%q", ev.Data); err != nil {
		return err
	}
	ev, err = p.Next()
	if err != nil {
		return err
	}
	return checkf(ev.Data == "two", "CRLF 解析失败：%q", ev.Data)
}

func testSSEParserEOFTail() error {
	// 没有结尾空行，最后一条事件仍应被分发。
	p := newSSEParser(strings.NewReader("data: last"))
	ev, err := p.Next()
	if err != nil {
		return err
	}
	if err := checkf(ev.Data == "last", "data=%q", ev.Data); err != nil {
		return err
	}
	_, err = p.Next()
	return checkf(errors.Is(err, io.EOF), "期望 EOF，实际 %v", err)
}

// --- 主题匹配 ---------------------------------------------------------------

func testTopicMatcher() error {
	table := []struct {
		pattern string
		topic   string
		want    bool
	}{
		{"a.b.c", "a.b.c", true},
		{"a.b.c", "a.b.d", false},
		{"a.*.c", "a.x.c", true},
		{"a.*.c", "a.x.y.c", false},
		{"a.#", "a", true},
		{"a.#", "a.b.c.d", true},
		{"a.b.#", "a.b", true},
		{"#", "anything.at.all", true},
		{"A.B.C", "a.b.c", true},
	}
	for _, tc := range table {
		m := newTopicMatcher()
		if _, err := m.Add(tc.pattern); err != nil {
			return fmt.Errorf("注册 %q 失败：%w", tc.pattern, err)
		}
		got := m.MatchAny(tc.topic)
		if got != tc.want {
			return fmt.Errorf("模式 %q 匹配 %q = %v，期望 %v", tc.pattern, tc.topic, got, tc.want)
		}
	}

	m := newTopicMatcher()
	m.Add("a.*")
	m.Add("a.#")
	hits := m.Match("a.b")
	sort.Strings(hits)
	if err := checkf(strings.Join(hits, ",") == "a.#,a.*", "命中的模式=%v", hits); err != nil {
		return err
	}
	if !m.Remove("a.*") {
		return errors.New("Remove 应返回 true")
	}
	if m.Len() != 1 {
		return fmt.Errorf("剩余模式数=%d", m.Len())
	}
	return nil
}

func testTopicValidation() error {
	good := []string{"a", "a.b.c", "a.*", "a.#", "#", "build-123.x_y"}
	bad := []string{"", "a..#", "a.#.c", "a*b", "a.c#"}
	for _, g := range good {
		if err := validPattern(g, 256); err != nil {
			return fmt.Errorf("%q 应当合法：%w", g, err)
		}
	}
	for _, b := range bad {
		if err := validPattern(b, 256); err == nil {
			return fmt.Errorf("%q 应当非法", b)
		}
	}
	return nil
}

// --- 补发缓冲 ---------------------------------------------------------------

func testReplayBuffer() error {
	rb := newReplayBuffer(4, time.Minute)
	for i := 1; i <= 10; i++ {
		rb.Append(Event{Seq: uint64(i), ID: fmt.Sprintf("id-%d", i), Topic: "t", Type: "event"})
	}
	if rb.Len() != 4 {
		return fmt.Errorf("Len=%d", rb.Len())
	}
	events := rb.Since(6)
	if len(events) != 4 {
		return fmt.Errorf("Since(6) 返回 %d 条", len(events))
	}
	for i, ev := range events {
		want := uint64(7 + i)
		if ev.Seq != want {
			return fmt.Errorf("第 %d 条 seq=%d 期望 %d", i, ev.Seq, want)
		}
	}
	if seq, ok := rb.SeqOfID("id-10"); !ok || seq != 10 {
		return fmt.Errorf("SeqOfID(id-10)=%d,%v", seq, ok)
	}
	if _, ok := rb.SeqOfID("id-1"); ok {
		return errors.New("已被覆盖的 id 不应还能查到")
	}
	min, max := rb.Bounds()
	if max != 10 || min != 7 {
		return fmt.Errorf("Bounds=(%d,%d)", min, max)
	}
	if got := rb.Since(10); len(got) != 0 {
		return fmt.Errorf("Since(10) 应为空，实际 %d", len(got))
	}
	if got := rb.Since(0); len(got) != 4 {
		return fmt.Errorf("Since(0)=%d", len(got))
	}
	return nil
}

func testReplayBufferDisabled() error {
	rb := newReplayBuffer(0, time.Minute)
	rb.Append(Event{Seq: 1, Topic: "t"})
	if rb.Len() != 0 {
		return errors.New("关闭补发时 Len 应为 0")
	}
	if len(rb.Since(0)) != 0 {
		return errors.New("关闭补发时 Since 应为空")
	}
	if _, ok := rb.SeqOfID("x"); ok {
		return errors.New("关闭补发时不应有 id 索引")
	}
	return nil
}

// --- 编解码 -----------------------------------------------------------------

func testEventCodec() error {
	ev := Event{
		Seq:   7,
		ID:    "abc",
		Topic: "demo.test",
		Type:  "event",
		Time:  time.Unix(1700000000, 0).UTC(),
		Data:  json.RawMessage(`{"n":1}`),
		Meta:  map[string]string{"k": "v"},
	}
	raw, err := EncodeEvent(CodecJSON, ev)
	if err != nil {
		return err
	}
	out, err := DecodeEvents(CodecJSON, raw)
	if err != nil {
		return err
	}
	if len(out) != 1 || out[0].Seq != 7 || out[0].Topic != "demo.test" {
		return fmt.Errorf("JSON 编解码不一致：%+v", out)
	}

	nd, err := EncodeEvent(CodecNDJSON, ev)
	if err != nil {
		return err
	}
	nd2, err := EncodeEvent(CodecNDJSON, Event{Seq: 8, Topic: "x"})
	if err != nil {
		return err
	}
	batch := append(nd, nd2...)
	batch = append(batch, '\n')
	events, err := DecodeEvents(CodecNDJSON, batch)
	if err != nil {
		return err
	}
	if len(events) != 2 || events[1].Topic != "x" {
		return fmt.Errorf("NDJSON 解码结果：%+v", events)
	}
	if _, err := DecodeEvents(Codec("xml"), raw); err == nil {
		return errors.New("未知编码应当报错")
	}
	return nil
}

// --- 转换管道 ---------------------------------------------------------------

func testTransformRedact() error {
	tr := newRedactTransform([]string{"password", "token"})
	ev := Event{Topic: "t", Data: json.RawMessage(`{"user":"a","password":"p@ss","nested":{"token":"tk","ok":1},"list":[{"password":"x"}]}`)}
	out, ok := tr.Apply(ev)
	if !ok {
		return errors.New("脱敏不应丢弃事件")
	}
	var m map[string]any
	if err := json.Unmarshal(out.Data, &m); err != nil {
		return err
	}
	if m["password"] != "***" {
		return fmt.Errorf("顶层 password=%v", m["password"])
	}
	nested, _ := m["nested"].(map[string]any)
	if nested == nil || nested["token"] != "***" {
		return fmt.Errorf("嵌套 token=%v", nested)
	}
	if nested["ok"] != float64(1) {
		return fmt.Errorf("非敏感字段被改动：%v", nested["ok"])
	}
	list, _ := m["list"].([]any)
	if len(list) != 1 {
		return fmt.Errorf("数组长度=%d", len(list))
	}
	first, _ := list[0].(map[string]any)
	return checkf(first["password"] == "***", "数组内 password=%v", first["password"])
}

func testTransformFilterAndRewrite() error {
	deny, err := newTopicFilterTransform(`^internal\.`, false)
	if err != nil {
		return err
	}
	if _, ok := deny.Apply(Event{Topic: "internal.x"}); ok {
		return errors.New("internal.x 应被过滤")
	}
	if _, ok := deny.Apply(Event{Topic: "public.x"}); !ok {
		return errors.New("public.x 不应被过滤")
	}

	allow, err := newTopicFilterTransform(`^public\.`, true)
	if err != nil {
		return err
	}
	if _, ok := allow.Apply(Event{Topic: "other.x"}); ok {
		return errors.New("allow 模式应丢弃未命中事件")
	}

	rw, err := newTopicRewriteTransform(`^ingest\.(.*)$`, `public.$1`)
	if err != nil {
		return err
	}
	ev, ok := rw.Apply(Event{Topic: "ingest.build.done"})
	if !ok {
		return errors.New("重写不应丢弃")
	}
	if ev.Topic != "public.build.done" {
		return fmt.Errorf("重写结果=%q", ev.Topic)
	}

	if _, err := newTopicFilterTransform(`(`, true); err == nil {
		return errors.New("非法正则应报错")
	}
	return nil
}

func testTransformDedupe() error {
	tr := newDedupeTransform(time.Minute, 100)
	ev := Event{ID: "same", Topic: "t"}
	if _, ok := tr.Apply(ev); !ok {
		return errors.New("首次出现不应丢弃")
	}
	if _, ok := tr.Apply(ev); ok {
		return errors.New("重复 ID 应被丢弃")
	}
	if _, ok := tr.Apply(Event{ID: "", Topic: "t"}); !ok {
		return errors.New("空 ID 不应参与去重")
	}
	return nil
}

func testTransformRateLimit() error {
	tr := newRateLimitTransform(10)
	passed, dropped := 0, 0
	for i := 0; i < 40; i++ {
		if _, ok := tr.Apply(Event{Topic: "burst", Seq: uint64(i)}); ok {
			passed++
		} else {
			dropped++
		}
	}
	if dropped == 0 {
		return errors.New("突发流量应当被限速丢弃一部分")
	}
	if passed > 11 {
		return fmt.Errorf("放行过多：%d", passed)
	}
	// 另一个 topic 独立计数。
	if _, ok := tr.Apply(Event{Topic: "other"}); !ok {
		return errors.New("不同 topic 应独立限速")
	}
	return nil
}

func testTransformTypeMap() error {
	tr := newTypeTransform(map[string]string{
		"warning": "alert",
		"message": "event",
	}, []string{"event", "alert", "system"})

	cases := []struct{ in, want string }{
		{"warning", "alert"},
		{"WARNING", "alert"},
		{"message", "event"},
		{"unknown-type", "event"},
		{"system", "system"},
	}
	for _, c := range cases {
		ev, _ := tr.Apply(Event{Topic: "t", Type: c.in})
		if ev.Type != c.want {
			return fmt.Errorf("type %q -> %q，期望 %q", c.in, ev.Type, c.want)
		}
	}
	return nil
}

// --- 长轮询 ----------------------------------------------------------------

func testLongPollItemMapping() error {
	cfg := DefaultConfig()
	spec := UpstreamSpec{
		Name:        "lp",
		Kind:        UpstreamLongPoll,
		URL:         "http://example.invalid/poll",
		Topic:       "fallback.topic",
		TopicPrefix: "tenant",
	}
	lp := newLongPollUpstream(spec, cfg, testLogger(), newMetrics())

	item, ok := lp.parseItem(json.RawMessage(`{"id":"e1","topic":"a.b","type":"warning","data":{"n":1}}`))
	if !ok {
		return errors.New("解析条目失败")
	}
	ev := lp.mapItem(item)
	if ev.Topic != "tenant.a.b" {
		return fmt.Errorf("topic=%q", ev.Topic)
	}
	if ev.Source != "lp" || ev.Meta["transport"] != "longpoll" {
		return fmt.Errorf("元信息不符：%+v", ev)
	}

	// 没有 data 字段时，整个对象作为负载。
	item2, ok := lp.parseItem(json.RawMessage(`{"id":"e2","raw":"value"}`))
	if !ok {
		return errors.New("解析裸条目失败")
	}
	if string(item2.Data) == "" || item2.Data[0] != '{' {
		return fmt.Errorf("裸条目负载=%s", item2.Data)
	}
	ev2 := lp.mapItem(item2)
	if ev2.Topic != "tenant.fallback.topic" {
		return fmt.Errorf("回退 topic=%q", ev2.Topic)
	}

	// 无 id 时按 seq 合成。
	item3, _ := lp.parseItem(json.RawMessage(`{"seq":9,"topic":"x","data":1}`))
	if item3.ID == "" {
		return errors.New("缺少合成 ID")
	}
	return nil
}

func testParseCursor() error {
	cases := []struct {
		raw  string
		want string
	}{
		{`"abc"`, "abc"},
		{`42`, "42"},
		{`null`, ""},
		{``, ""},
		{`99999999999999999999`, "99999999999999999999"},
	}
	for _, c := range cases {
		got := parseCursor(json.RawMessage(c.raw))
		if got != c.want {
			return fmt.Errorf("parseCursor(%s)=%q，期望 %q", c.raw, got, c.want)
		}
	}
	return nil
}

// testLongPollHTTPParsing 用真实的 HTTP 服务验证「自定义 items/cursor 字段 +
// 数字游标 + 204 空轮询」这三种常见上游形态。
func testLongPollHTTPParsing() error {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		cursor := r.URL.Query().Get("cursor")
		w.Header().Set("Content-Type", "application/json")
		switch cursor {
		case "":
			// 注意 cursor 是数字，且 items/cursor 字段名都是自定义的。
			io.WriteString(w, `{"next":1719000000123,"list":[{"seq":1,"topic":"t.one","type":"warning","data":{"n":1}}]}`)
		case "1719000000123":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected cursor: "+cursor, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	spec := UpstreamSpec{
		Name:        "lp",
		Kind:        UpstreamLongPoll,
		URL:         srv.URL + "/poll",
		Topic:       "fallback",
		ItemsField:  "list",
		CursorField: "next",
	}
	lp := newLongPollUpstream(spec, cfg, testLogger(), newMetrics())

	var events []Event
	n, empty, err := lp.pollOnce(context.Background(), func(e Event) { events = append(events, e) })
	if err != nil {
		return err
	}
	if n != 1 || empty {
		return fmt.Errorf("首次轮询 n=%d empty=%v", n, empty)
	}
	if lp.cursor != "1719000000123" {
		return fmt.Errorf("游标=%q", lp.cursor)
	}
	if len(events) != 1 || events[0].Topic != "t.one" || events[0].ID == "" {
		return fmt.Errorf("事件映射结果=%+v", events)
	}

	n, empty, err = lp.pollOnce(context.Background(), func(Event) {})
	if err != nil {
		return err
	}
	if n != 0 || !empty {
		return fmt.Errorf("空轮询 n=%d empty=%v", n, empty)
	}
	if hits.Load() != 2 {
		return fmt.Errorf("请求次数=%d", hits.Load())
	}

	// 上游返回非法 JSON 时应报错而不是静默。
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `<html>oops</html>`)
	}))
	defer badSrv.Close()
	spec.URL = badSrv.URL
	lp2 := newLongPollUpstream(spec, cfg, testLogger(), newMetrics())
	if _, _, err := lp2.pollOnce(context.Background(), func(Event) {}); err == nil {
		return errors.New("非 JSON 响应应当报错")
	}
	return nil
}

func testBackoffBounds() error {
	bo := newBackoff(10*time.Millisecond, 100*time.Millisecond)
	for i := 0; i < 40; i++ {
		d := bo.Next()
		if d < 7*time.Millisecond {
			return fmt.Errorf("第 %d 次退避过短：%s", i, d)
		}
		if d > 130*time.Millisecond {
			return fmt.Errorf("第 %d 次退避过长：%s", i, d)
		}
	}
	bo.Reset()
	if d := bo.Next(); d > 15*time.Millisecond {
		return fmt.Errorf("Reset 后仍为 %s", d)
	}
	return nil
}

// --- 参数解析 ---------------------------------------------------------------

func testParseUpstreamSpec() error {
	raw := "name=b,kind=longpoll,url=http://127.0.0.1:9000/poll,prefix=build,interval=250ms,batch=50,header.X-Tenant=abc,header.Authorization=Bearer x"
	spec, err := parseUpstreamSpec(raw)
	if err != nil {
		return err
	}
	if spec.Name != "b" || spec.Kind != UpstreamLongPoll {
		return fmt.Errorf("基础字段不符：%+v", spec)
	}
	if spec.TopicPrefix != "build" || spec.PollInterval != 250*time.Millisecond || spec.MaxBatch != 50 {
		return fmt.Errorf("扩展字段不符：%+v", spec)
	}
	if spec.Headers["X-Tenant"] != "abc" || spec.Headers["Authorization"] != "Bearer x" {
		return fmt.Errorf("头字段不符：%+v", spec.Headers)
	}

	if _, err := parseUpstreamSpec("kind=sse,url=http://x"); err == nil {
		return errors.New("缺少 name 应报错")
	}
	if _, err := parseUpstreamSpec("name=x,kind=sse,url=http://x,bogus=1"); err == nil {
		return errors.New("未知字段应报错")
	}
	// 默认 kind 为 sse。
	spec2, err := parseUpstreamSpec("name=x,url=http://x/y")
	if err != nil {
		return err
	}
	if spec2.Kind != UpstreamSSE {
		return fmt.Errorf("默认 kind=%q", spec2.Kind)
	}
	return nil
}

func testLoadUpstreamsFile() error {
	dir := os.TempDir()
	f, err := os.CreateTemp(dir, "wsgw-upstreams-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	content := `[
	  {"name":"build","kind":"sse","url":"http://127.0.0.1:9000/events","prefix":"Build.",
	   "headers":{"X-Tenant":"acme"}},
	  {"name":"alerts","url":"http://127.0.0.1:9000/poll","interval":"1.5s","batch":50,
	   "cursorField":"next","itemsField":"data","disabled":true}
	]`
	if _, err := f.WriteString(content); err != nil {
		return err
	}
	f.Close()

	specs, err := loadUpstreamsFile(f.Name())
	if err != nil {
		return err
	}
	if len(specs) != 2 {
		return fmt.Errorf("解析出 %d 个上游", len(specs))
	}
	if specs[0].Kind != UpstreamSSE || specs[0].TopicPrefix != "build" {
		return fmt.Errorf("首个上游=%+v", specs[0])
	}
	if specs[0].Headers["X-Tenant"] != "acme" {
		return fmt.Errorf("headers=%v", specs[0].Headers)
	}
	if specs[1].Kind != UpstreamSSE {
		return fmt.Errorf("缺省 kind 应为 sse，实际 %q", specs[1].Kind)
	}
	if specs[1].PollInterval != 1500*time.Millisecond || specs[1].MaxBatch != 50 {
		return fmt.Errorf("第二个上游=%+v", specs[1])
	}
	if !specs[1].Disabled {
		return errors.New("disabled 未生效")
	}
	// 合并后的配置应能通过整体校验。
	cfg := DefaultConfig()
	cfg.Upstreams = specs
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("合并后的配置非法：%w", err)
	}

	// 非法 kind。
	bad, err := os.CreateTemp(dir, "wsgw-bad-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(bad.Name())
	bad.WriteString(`[{"name":"x","kind":"kafka","url":"http://x"}]`)
	bad.Close()
	if _, err := loadUpstreamsFile(bad.Name()); err == nil {
		return errors.New("非法 kind 应当报错")
	}
	if _, err := loadUpstreamsFile(bad.Name() + ".not-exist"); err == nil {
		return errors.New("不存在的文件应当报错")
	}
	return nil
}

func testSplitTopLevel() error {
	parts := splitTopLevel("a=1,b={x,y},c=3", ',')
	want := []string{"a=1", "b={x,y}", "c=3"}
	if len(parts) != len(want) {
		return fmt.Errorf("切分结果=%v", parts)
	}
	for i := range want {
		if parts[i] != want[i] {
			return fmt.Errorf("第 %d 段=%q 期望 %q", i, parts[i], want[i])
		}
	}
	return nil
}

func testParseLogLevel() error {
	cases := map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"WARN":  slog.LevelWarn,
		"error": slog.LevelError,
		"":      slog.LevelInfo,
	}
	for in, want := range cases {
		got, err := parseLogLevel(in)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("%q -> %v，期望 %v", in, got, want)
		}
	}
	if _, err := parseLogLevel("verbose"); err == nil {
		return errors.New("未知级别应报错")
	}
	return nil
}

func testOriginAndSubprotocol() error {
	if !originAllowed("", nil) {
		return errors.New("空 Origin 应放行")
	}
	if !originAllowed("http://a.example", nil) {
		return errors.New("未配置白名单时应放行")
	}
	if !originAllowed("http://a.example", []string{"a.example"}) {
		return errors.New("host 命中应放行")
	}
	if originAllowed("http://b.example", []string{"http://a.example"}) {
		return errors.New("未命中应拒绝")
	}
	if !originAllowed("http://anything", []string{"*"}) {
		return errors.New("* 应放行全部")
	}

	if got := selectSubprotocol("foo, gateway.v1"); got != "gateway.v1" {
		return fmt.Errorf("子协议选择=%q", got)
	}
	if got := selectSubprotocol("foo"); got != "" {
		return fmt.Errorf("不应选出 %q", got)
	}
	return nil
}

func testDemoStream() error {
	d := newDemoService(testLogger())
	d.ensureStarted()
	d.append(demoItem{Topic: "demo.manual", Type: "event", Data: json.RawMessage(`{"n":1}`)})
	d.append(demoItem{Topic: "demo.manual", Type: "event", Data: json.RawMessage(`{"n":2}`)})
	items := d.since(0, 0)
	if len(items) < 2 {
		return fmt.Errorf("演示流条目数=%d", len(items))
	}
	if items[len(items)-1].Seq != d.next {
		return fmt.Errorf("最后一条 seq=%d, next=%d", items[len(items)-1].Seq, d.next)
	}
	if got := d.since(items[len(items)-1].Seq, 0); len(got) != 0 {
		return fmt.Errorf("游标之后应为空，实际 %d", len(got))
	}
	return nil
}

func testMsgLimiter() error {
	l := newMsgLimiter(100) // 桶容量 = 100*2
	passed := 0
	for i := 0; i < 400; i++ {
		if l.Allow() {
			passed++
		}
	}
	// 循环本身耗时极短，理论上只能放行桶容量那么多。
	if passed < 200 || passed > 202 {
		return fmt.Errorf("放行 %d 条，期望约 200", passed)
	}
	// 等待一段时间后应恢复少量配额。
	time.Sleep(60 * time.Millisecond)
	if !l.Allow() {
		return errors.New("等待后应当恢复配额")
	}
	return nil
}

// startWSFeedServer 启动一个只发不收的上游 WebSocket 服务。
func startWSFeedServer(messages []string) (string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srvCfg := DefaultConfig()
	m := newMetrics()
	mux := http.NewServeMux()
	mux.HandleFunc("/feed", func(w http.ResponseWriter, r *http.Request) {
		ws, _, err := upgradeWebSocket(w, r, srvCfg, m)
		if err != nil {
			return
		}
		defer ws.Close()
		for _, msg := range messages {
			if err := ws.fw.writeText([]byte(msg), 0); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		// 发完消息后保持一小段时间，模拟「上游在线但暂无数据」。
		time.Sleep(200 * time.Millisecond)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	return "ws://" + ln.Addr().String() + "/feed", func() { _ = srv.Close() }, nil
}

func testWSUpstreamBridge() error {
	messages := []string{
		`{"topic":"up.alpha","type":"warning","id":"w1","data":{"n":1}}`,
		`{"topic":"up.beta","data":{"n":2}}`,
		`plain-text-payload`,
	}
	feedURL, stopFeed, err := startWSFeedServer(messages)
	if err != nil {
		return err
	}
	defer stopFeed()

	cfg := DefaultConfig()
	cfg.Heartbeat = 200 * time.Millisecond
	cfg.DialTimeout = 3 * time.Second
	cfg.BackoffMin = 50 * time.Millisecond
	cfg.BackoffMax = 200 * time.Millisecond
	spec := UpstreamSpec{Name: "feed", Kind: UpstreamWS, URL: feedURL, TopicPrefix: "br"}
	up := newWSUpstream(spec, cfg, testLogger(), newMetrics())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	events := make(chan Event, 16)
	done := make(chan error, 1)
	go func() { done <- up.Run(ctx, func(e Event) { events <- e }) }()

	var got []Event
	deadline := time.After(6 * time.Second)
	for len(got) < 3 {
		select {
		case ev := <-events:
			got = append(got, ev)
		case <-deadline:
			return fmt.Errorf("只收到 %d 条上游事件", len(got))
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		return errors.New("取消后上游没有及时退出")
	}

	if got[0].Topic != "br.up.alpha" || got[0].Type != "alert" {
		// 注意：Type 在这里仍是 warning，类型归一化发生在中枢管道里。
		if got[0].Type != "warning" {
			return fmt.Errorf("首条事件=%+v", got[0])
		}
	}
	if got[0].ID != "w1" || got[0].Source != "feed" {
		return fmt.Errorf("首条事件元信息=%+v", got[0])
	}
	if got[1].Topic != "br.up.beta" {
		return fmt.Errorf("第二条 topic=%q", got[1].Topic)
	}
	if got[2].Topic != "br.ws.feed" {
		return fmt.Errorf("第三条 topic=%q", got[2].Topic)
	}
	var wrapped map[string]string
	if err := json.Unmarshal(got[2].Data, &wrapped); err != nil {
		return fmt.Errorf("纯文本负载未包装：%s", got[2].Data)
	}
	if wrapped["text"] != "plain-text-payload" {
		return fmt.Errorf("包装后的文本=%q", wrapped["text"])
	}
	return nil
}

func testAuthAndHTTPEvents() error {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Heartbeat = 2 * time.Second
	cfg.IdleTimeout = 10 * time.Second
	cfg.Tokens = []string{"s3cret"}
	cfg.ReplaySize = 64

	g, cleanup, err := startTestGateway(cfg)
	if err != nil {
		return err
	}
	defer cleanup()
	base := "http://" + g.Addr()

	// 无令牌：预期 401。
	resp, err := http.Get(base + "/ws")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		return fmt.Errorf("无令牌握手状态码=%d", resp.StatusCode)
	}

	// 错误令牌：握手失败。
	badHeader := http.Header{"Authorization": []string{"Bearer nope"}}
	if ws, _, err := dialWebSocket(context.Background(), "ws://"+g.Addr()+"/ws", badHeader, 2*time.Second); err == nil {
		ws.Close()
		return errors.New("错误令牌不应握手成功")
	}

	// 正确令牌（走 query 参数）。
	ws, _, err := dialWebSocket(context.Background(), "ws://"+g.Addr()+"/ws?token=s3cret", nil, 3*time.Second)
	if err != nil {
		return fmt.Errorf("正确令牌握手失败：%w", err)
	}
	defer ws.Close()
	if _, err := readServerMessage(ws, 3*time.Second); err != nil {
		return err
	}

	// 写入两条事件，再用 HTTP 拉模式取回。
	if err := publishHTTP(base, "e2e.http.one", map[string]any{"a": 1}); err != nil {
		return err
	}
	if err := publishHTTP(base, "e2e.other", map[string]any{"a": 2}); err != nil {
		return err
	}
	if err := publishHTTP(base, "e2e.http.two", map[string]any{"a": 3}); err != nil {
		return err
	}

	// 未携带令牌时同样应被拒绝。
	resp, err = http.Get(base + "/api/events?since=0")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		return fmt.Errorf("无令牌 /api/events 状态码=%d", resp.StatusCode)
	}

	eventsURL := base + "/api/events?since=0&limit=10&token=s3cret&topics=" + url.QueryEscape("e2e.http.#")
	resp, err = http.Get(eventsURL)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("/api/events 状态码=%d body=%s", resp.StatusCode, body)
	}
	events, err := DecodeEvents(CodecNDJSON, body)
	if err != nil {
		return err
	}
	if len(events) != 2 {
		return fmt.Errorf("过滤后事件数=%d：%s", len(events), body)
	}
	for _, ev := range events {
		if !strings.HasPrefix(ev.Topic, "e2e.http.") {
			return fmt.Errorf("过滤失效：%q", ev.Topic)
		}
	}

	// 非法参数。
	resp, err = http.Get(base + "/api/events?since=abc&token=s3cret")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		return fmt.Errorf("非法 since 状态码=%d", resp.StatusCode)
	}
	return nil
}

func testSSEDownstream() error {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Heartbeat = 2 * time.Second
	cfg.IdleTimeout = 10 * time.Second
	cfg.ReplaySize = 64

	g, cleanup, err := startTestGateway(cfg)
	if err != nil {
		return err
	}
	defer cleanup()
	base := "http://" + g.Addr()

	if err := publishHTTP(base, "sse.down.one", map[string]any{"n": 1}); err != nil {
		return err
	}
	if err := publishHTTP(base, "sse.down.two", map[string]any{"n": 2}); err != nil {
		return err
	}
	if err := publishHTTP(base, "other.topic", map[string]any{"n": 3}); err != nil {
		return err
	}

	resp, err := http.Get(base + "/api/sse?since=0&topics=" + url.QueryEscape("sse.down.#"))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("/api/sse 状态码=%d body=%s", resp.StatusCode, b)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		return fmt.Errorf("Content-Type=%q", ct)
	}

	// 用网关自己的 SSE 解析器读回事件，天然验证了「网关输出可被标准
	// EventSource 语义消费」这一契约。
	type result struct {
		events []*sseEvent
		err    error
	}
	ch := make(chan result, 1)
	go func() {
		p := newSSEParser(resp.Body)
		var out []*sseEvent
		for len(out) < 2 {
			ev, err := p.Next()
			if err != nil {
				ch <- result{out, err}
				return
			}
			out = append(out, ev)
		}
		ch <- result{out, nil}
	}()

	select {
	case r := <-ch:
		if r.err != nil {
			return fmt.Errorf("读取 SSE 下游失败（已收到 %d 条）：%w", len(r.events), r.err)
		}
		if len(r.events) != 2 {
			return fmt.Errorf("收到 %d 条事件", len(r.events))
		}
		if !strings.Contains(r.events[0].Data, "sse.down.one") {
			return fmt.Errorf("首条事件=%s", r.events[0].Data)
		}
		if !strings.Contains(r.events[1].Data, "sse.down.two") {
			return fmt.Errorf("第二条事件=%s", r.events[1].Data)
		}
		if r.events[0].ID == "" || r.events[1].ID == "" {
			return errors.New("SSE 下游缺少 id 字段，无法续传")
		}
	case <-time.After(8 * time.Second):
		return errors.New("等待 SSE 下游事件超时")
	}
	return nil
}

func testAuthorizeRequest() error {
	tokens := []string{"alpha", "beta"}
	mk := func(h map[string]string, query string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/ws"+query, nil)
		for k, v := range h {
			r.Header.Set(k, v)
		}
		return r
	}
	cases := []struct {
		name  string
		req   *http.Request
		token []string
		want  bool
	}{
		{"no-tokens-configured", mk(nil, ""), nil, true},
		{"bearer-ok", mk(map[string]string{"Authorization": "Bearer alpha"}, ""), tokens, true},
		{"bearer-lowercase-scheme", mk(map[string]string{"Authorization": "bearer beta"}, ""), tokens, true},
		{"token-case-sensitive", mk(map[string]string{"Authorization": "Bearer BETA"}, ""), tokens, false},
		{"bearer-wrong", mk(map[string]string{"Authorization": "Bearer gamma"}, ""), tokens, false},
		{"x-auth-token", mk(map[string]string{"X-Auth-Token": "beta"}, ""), tokens, true},
		{"query-token", mk(nil, "?token=alpha"), tokens, true},
		{"missing", mk(nil, ""), tokens, false},
		{"basic-scheme-ignored", mk(map[string]string{"Authorization": "Basic alpha"}, ""), tokens, false},
	}
	for _, c := range cases {
		if got := authorizeRequest(c.req, c.token); got != c.want {
			return fmt.Errorf("%s: got=%v want=%v", c.name, got, c.want)
		}
	}
	return nil
}

func testConfigValidation() error {
	if err := DefaultConfig().Validate(); err != nil {
		return fmt.Errorf("默认配置应当合法：%w", err)
	}
	bad := []func(*Config){
		func(c *Config) { c.Addr = "" },
		func(c *Config) { c.Path = "ws" },
		func(c *Config) { c.Heartbeat = 0 },
		func(c *Config) { c.IdleTimeout = c.Heartbeat },
		func(c *Config) { c.SendQueue = 0 },
		func(c *Config) { c.BackoffMax = time.Second; c.BackoffMin = time.Minute },
		func(c *Config) { c.MaxSessions = 0 },
		func(c *Config) {
			c.Upstreams = []UpstreamSpec{{Name: "a", Kind: UpstreamSSE}}
		},
		func(c *Config) {
			c.Upstreams = []UpstreamSpec{
				{Name: "a", Kind: UpstreamSSE, URL: "http://x"},
				{Name: "a", Kind: UpstreamSSE, URL: "http://y"},
			}
		},
		func(c *Config) {
			c.Upstreams = []UpstreamSpec{{Name: "a", Kind: "kafka", URL: "http://x"}}
		},
	}
	for i, mutate := range bad {
		c := DefaultConfig()
		mutate(c)
		if err := c.Validate(); err == nil {
			return fmt.Errorf("第 %d 个非法配置未被拒绝", i)
		}
	}
	return nil
}

// --- 端到端 ----------------------------------------------------------------

// startTestGateway 启动一个绑定随机端口的网关，返回网关与清理函数。
func startTestGateway(cfg *Config) (*gateway, func(), error) {
	log := newLogger(slog.LevelError, io.Discard)
	g, err := newGateway(cfg, log)
	if err != nil {
		return nil, nil, err
	}
	if err := g.Listen(); err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- g.Serve(ctx) }()

	cleanup := func() {
		cancel()
		shCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = g.Shutdown(shCtx)
		select {
		case <-serveErr:
		case <-time.After(3 * time.Second):
		}
	}
	return g, cleanup, nil
}

// readServerMessage 读一条下行消息并解析。
func readServerMessage(ws *wsConn, timeout time.Duration) (*serverMessage, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	_ = ws.conn.SetReadDeadline(time.Now().Add(timeout))
	opcode, payload, err := ws.ReadMessage()
	if err != nil {
		return nil, err
	}
	if opcode != opText {
		return nil, fmt.Errorf("期望文本帧，实际 %d", opcode)
	}
	var m serverMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, fmt.Errorf("下行消息不是合法 JSON：%s", payload)
	}
	return &m, nil
}

// sendClientMessage 以文本帧发送一条控制消息。
func sendClientMessage(ws *wsConn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return ws.fw.writeText(b, 0)
}

// publishHTTP 通过 /api/publish 注入事件。
func publishHTTP(base, topic string, data any) error {
	body, err := json.Marshal(map[string]any{"topic": topic, "data": data})
	if err != nil {
		return err
	}
	resp, err := http.Post(base+"/api/publish", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("publish 状态码 %d：%s", resp.StatusCode, b)
	}
	return nil
}

func testEndToEnd() error {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Heartbeat = 2 * time.Second
	cfg.IdleTimeout = 10 * time.Second
	cfg.ReplaySize = 128

	g, cleanup, err := startTestGateway(cfg)
	if err != nil {
		return err
	}
	defer cleanup()
	base := "http://" + g.Addr()
	ctx := context.Background()

	// 1) 健康检查。
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		return err
	}
	var health healthResponse
	_ = json.NewDecoder(resp.Body).Decode(&health)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || health.Status != "ok" {
		return fmt.Errorf("healthz=%d status=%q", resp.StatusCode, health.Status)
	}

	// 2) 非升级请求应被拒绝。
	resp, err = http.Get(base + "/ws")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		return fmt.Errorf("普通 GET /ws 状态码=%d", resp.StatusCode)
	}

	// 3) 先发布两条，验证 lastSeq 补发。
	if err := publishHTTP(base, "e2e.hist", map[string]any{"i": 1}); err != nil {
		return err
	}
	if err := publishHTTP(base, "e2e.hist", map[string]any{"i": 2}); err != nil {
		return err
	}

	// 4) 建立 WebSocket 连接。
	ws, _, err := dialWebSocket(ctx, "ws://"+g.Addr()+"/ws", nil, 5*time.Second)
	if err != nil {
		return err
	}
	defer ws.Close()

	welcome, err := readServerMessage(ws, 5*time.Second)
	if err != nil {
		return err
	}
	if welcome.Op != "welcome" || welcome.Session == "" {
		return fmt.Errorf("首帧不是 welcome：%+v", welcome)
	}

	if err := sendClientMessage(ws, map[string]any{
		"op":      "subscribe",
		"topics":  []string{"e2e.#"},
		"lastSeq": 0,
	}); err != nil {
		return err
	}

	var (
		replayed   bool
		histEvents int
	)
	for !replayed {
		m, err := readServerMessage(ws, 5*time.Second)
		if err != nil {
			return fmt.Errorf("等待补发时出错：%w", err)
		}
		switch m.Op {
		case "subscribed":
		case "event":
			histEvents++
		case "replayed":
			replayed = true
		case "error":
			return fmt.Errorf("收到错误：%s", m.Message)
		}
	}
	if histEvents != 2 {
		return fmt.Errorf("补发事件数=%d，期望 2", histEvents)
	}

	// 5) 实时事件。
	if err := publishHTTP(base, "e2e.live", map[string]any{"hello": "world"}); err != nil {
		return err
	}
	live, err := readUntilEvent(ws, "e2e.live", 5*time.Second)
	if err != nil {
		return err
	}
	if live.Seq == 0 {
		return errors.New("实时事件 seq 为 0")
	}

	// 6) 客户端上行发布：应收到 published 与广播回来的事件。
	if err := sendClientMessage(ws, map[string]any{
		"op":    "publish",
		"topic": "e2e.fromclient",
		"data":  map[string]any{"x": 1},
	}); err != nil {
		return err
	}
	gotPublished, gotEcho := false, false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !(gotPublished && gotEcho) {
		m, err := readServerMessage(ws, time.Until(deadline))
		if err != nil {
			return err
		}
		switch m.Op {
		case "published":
			gotPublished = m.ServerSeq > 0
		case "event":
			if m.Event != nil && m.Topic == "e2e.fromclient" {
				gotEcho = true
			}
		}
	}
	if !gotPublished || !gotEcho {
		return fmt.Errorf("published=%v echo=%v", gotPublished, gotEcho)
	}

	// 7) ping/pong。
	if err := sendClientMessage(ws, map[string]any{"op": "ping", "ts": 123}); err != nil {
		return err
	}
	pong, err := readUntilOp(ws, "pong", 5*time.Second)
	if err != nil {
		return err
	}
	if pong.Ts != 123 {
		return fmt.Errorf("pong ts=%d", pong.Ts)
	}

	// 8) stats 控制消息。
	if err := sendClientMessage(ws, map[string]any{"op": "stats"}); err != nil {
		return err
	}
	stats, err := readUntilOp(ws, "stats", 5*time.Second)
	if err != nil {
		return err
	}
	if stats.Stats == nil {
		return errors.New("stats 为空")
	}

	// 9) 指标接口。
	mresp, err := http.Get(base + "/metrics")
	if err != nil {
		return err
	}
	metricsBody, _ := io.ReadAll(io.LimitReader(mresp.Body, 1<<20))
	mresp.Body.Close()
	if !bytes.Contains(metricsBody, []byte(metricPrefix()+"sessions_total")) {
		return errors.New("指标输出缺少 sessions_total")
	}
	if !bytes.Contains(metricsBody, []byte(metricPrefix()+"messages_out_total")) {
		return errors.New("指标输出缺少 messages_out_total")
	}

	// 10) 调试接口。
	dresp, err := http.Get(base + "/debug/state")
	if err != nil {
		return err
	}
	var state map[string]any
	_ = json.NewDecoder(dresp.Body).Decode(&state)
	dresp.Body.Close()
	if _, ok := state["stats"]; !ok {
		return errors.New("debug/state 缺少 stats")
	}

	return nil
}

// readUntilEvent 读取直到收到指定 topic 的事件。
func readUntilEvent(ws *wsConn, topic string, timeout time.Duration) (*serverMessage, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m, err := readServerMessage(ws, time.Until(deadline))
		if err != nil {
			return nil, err
		}
		if m.Op == "event" && m.Event != nil && m.Topic == topic {
			return m, nil
		}
	}
	return nil, fmt.Errorf("在 %s 内没有收到 topic=%s 的事件", timeout, topic)
}

// readUntilOp 读取直到收到指定 op 的消息。
func readUntilOp(ws *wsConn, op string, timeout time.Duration) (*serverMessage, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m, err := readServerMessage(ws, time.Until(deadline))
		if err != nil {
			return nil, err
		}
		if m.Op == op {
			return m, nil
		}
	}
	return nil, fmt.Errorf("在 %s 内没有收到 op=%s 的消息", timeout, op)
}

func testEndToEndWithDemo() error {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Demo = true
	cfg.Heartbeat = 2 * time.Second
	cfg.IdleTimeout = 10 * time.Second

	g, cleanup, err := startTestGateway(cfg)
	if err != nil {
		return err
	}
	defer cleanup()

	ws, _, err := dialWebSocket(context.Background(), "ws://"+g.Addr()+"/ws", nil, 5*time.Second)
	if err != nil {
		return err
	}
	defer ws.Close()

	if _, err := readServerMessage(ws, 5*time.Second); err != nil {
		return err
	}
	if err := sendClientMessage(ws, map[string]any{"op": "subscribe", "topics": []string{"demo.#"}}); err != nil {
		return err
	}

	// 演示上游每 500ms 产出一条事件；12 秒内至少应收到 2 条。
	deadline := time.Now().Add(12 * time.Second)
	seen := 0
	for seen < 2 && time.Now().Before(deadline) {
		m, err := readServerMessage(ws, time.Until(deadline))
		if err != nil {
			return fmt.Errorf("等待演示事件失败（已收到 %d 条）：%w", seen, err)
		}
		if m.Op == "event" && m.Event != nil && strings.HasPrefix(m.Topic, "demo.") {
			seen++
		}
	}
	if seen < 2 {
		return fmt.Errorf("只收到 %d 条演示事件", seen)
	}

	// 演示上游应出现在健康检查里。
	resp, err := http.Get("http://" + g.Addr() + "/healthz")
	if err != nil {
		return err
	}
	var health healthResponse
	_ = json.NewDecoder(resp.Body).Decode(&health)
	resp.Body.Close()
	if len(health.Upstreams) < 2 {
		return fmt.Errorf("健康检查里的上游数=%d", len(health.Upstreams))
	}
	return nil
}
