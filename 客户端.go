// client/main.go - 多用户内网穿透客户端
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"bufio"
	"strconv"
)

///////////////////////////////////////////////////////////////////////////////
// 常量定义
///////////////////////////////////////////////////////////////////////////////

const (
	MaxMessageSize       = 1024 * 1024                  // 最大消息大小 1MB
	ReadTimeout          = 30 * time.Second             // 读取超时时间
	WriteTimeout         = 10 * time.Second             // 写入超时时间
	BufferSize           = 8192                         // 缓冲区大小
	HeartbeatInterval    = 20 * time.Second             // 心跳间隔时间
	ReconnectInterval    = 5 * time.Second              // 重连间隔时间
	MaxReconnectAttempts = 10                           // 最大重连次数
)

///////////////////////////////////////////////////////////////////////////////
// 类型定义
///////////////////////////////////////////////////////////////////////////////

// 端口分配响应结构
type PortAllocation struct {
	ClientPort int    `json:"client_port"`            // 客户端连接端口
	PublicPort int    `json:"public_port"`            // 外网访问端口
	Message    string `json:"message"`                // 响应消息
	Success    bool   `json:"success"`                // 是否成功
}

// Minecraft客户端
type MinecraftClient struct {
	serverHost       string                             // 服务器主机地址
	serverPort       int                                // 服务器端口
	mcHost           string                             // MC主机地址
	mcPort           int                                // MC端口
	clientPort       int                                // 客户端端口
	publicPort       int                                // 公网端口
	serverConn       atomic.Pointer[net.Conn]           // 服务器连接
	mcConnections    sync.Map                           // MC连接映射表
	ctx              context.Context                    // 上下文
	cancel           context.CancelFunc                 // 取消函数
	wg               sync.WaitGroup                     // 等待组
	stats            ClientStats                        // 客户端统计信息
	isConnected      atomic.Bool                        // 连接状态
	logFile          *os.File                           // 日志文件
}

// 客户端统计信息
type ClientStats struct {
	totalReconnects   atomic.Uint64                     // 总重连次数
	bytesTransferred  atomic.Uint64                     // 传输字节数
	activeMCConns     atomic.Uint32                     // 活跃MC连接数
	totalMCConns      atomic.Uint64                     // 总MC连接数
}

///////////////////////////////////////////////////////////////////////////////
// 客户端方法
///////////////////////////////////////////////////////////////////////////////

// 创建新的Minecraft客户端
func NewMinecraftClient(serverHost string, serverPort int, mcHost string, mcPort int) *MinecraftClient {
	ctx, cancel := context.WithCancel(context.Background())
	
	// 创建或清空日志文件
	logFile, err := os.Create("app.log")
	if err != nil {
		panic(fmt.Sprintf("无法创建日志文件: %v", err))
	}
	
	return &MinecraftClient{
		serverHost: serverHost,
		serverPort: serverPort,
		mcHost:     mcHost,
		mcPort:     mcPort,
		ctx:        ctx,
		cancel:     cancel,
		logFile:    logFile,
	}
}

// 请求端口分配
func (c *MinecraftClient) requestPortAllocation() (*PortAllocation, error) {
	// 连接端口分配服务
	conn, err := net.DialTimeout("tcp", 
		fmt.Sprintf("%s:%d", c.serverHost, c.serverPort), 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("连接端口分配服务失败: %v", err)
	}
	defer conn.Close()
	
	// 读取响应
	buffer := make([]byte, 4)
	conn.SetReadDeadline(time.Now().Add(ReadTimeout))
	if _, err := conn.Read(buffer); err != nil {
		return nil, fmt.Errorf("读取响应长度失败: %v", err)
	}
	
	// 检查消息长度
	msgLen := binary.BigEndian.Uint32(buffer)
	if msgLen > MaxMessageSize {
		return nil, fmt.Errorf("响应消息过大: %d bytes", msgLen)
	}
	
	// 读取响应数据
	responseData := make([]byte, msgLen)
	if _, err := conn.Read(responseData); err != nil {
		return nil, fmt.Errorf("读取响应数据失败: %v", err)
	}
	
	// 解析响应
	var allocation PortAllocation
	if err := json.Unmarshal(responseData, &allocation); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}
	
	return &allocation, nil
}

// 连接到MC服务器
func (c *MinecraftClient) connectToMC(connID uint32) net.Conn {
	// 建立MC连接
	mcConn, err := net.DialTimeout("tcp", 
		fmt.Sprintf("%s:%d", c.mcHost, c.mcPort), 10*time.Second)
	if err != nil {
		return nil
	}
	
	// 存储连接信息
	c.mcConnections.Store(connID, mcConn)
	c.stats.activeMCConns.Add(1)
	c.stats.totalMCConns.Add(1)
	
	// 启动MC数据转发协程
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.forwardMCData(connID, mcConn)
	}()
	
	return mcConn
}

// 移除MC连接
func (c *MinecraftClient) removeMCConnection(connID uint32) {
	if conn, loaded := c.mcConnections.LoadAndDelete(connID); loaded {
		if mcConn, ok := conn.(net.Conn); ok {
			mcConn.Close()
		}
		c.stats.activeMCConns.Add(^uint32(0))
	}
}

// 转发MC数据
func (c *MinecraftClient) forwardMCData(connID uint32, mcConn net.Conn) {
	defer func() {
		c.removeMCConnection(connID)
	}()
	
	// 初始化读取缓冲区
	readBuf := make([]byte, BufferSize)
	
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}
		
		// 读取MC数据
		mcConn.SetReadDeadline(time.Now().Add(ReadTimeout))
		n, err := mcConn.Read(readBuf)
		if err != nil {
			return
		}
		
		// 获取服务器连接
		serverConn := c.serverConn.Load()
		if serverConn == nil || !c.isConnected.Load() {
			return
		}
		
		// 构造转发消息
		message := make([]byte, 4+4+n)
		binary.BigEndian.PutUint32(message[:4], uint32(4+n))
		binary.BigEndian.PutUint32(message[4:8], connID)
		copy(message[8:], readBuf[:n])
		
		// 发送数据到服务器
		(*serverConn).SetWriteDeadline(time.Now().Add(WriteTimeout))
		if _, err := (*serverConn).Write(message); err != nil {
			return
		}
		
		c.stats.bytesTransferred.Add(uint64(len(message)))
	}
}

// 处理服务器数据
func (c *MinecraftClient) handleServerData(data []byte) {
	if len(data) < 4 {
		return
	}
	
	// 解析连接ID和负载数据
	connID := binary.BigEndian.Uint32(data[:4])
	payload := data[4:]
	
	// 获取或创建MC连接
	var mcConn net.Conn
	if conn, exists := c.mcConnections.Load(connID); exists {
		mcConn = conn.(net.Conn)
	} else {
		mcConn = c.connectToMC(connID)
		if mcConn == nil {
			return
		}
	}
	
	// 发送数据到MC连接
	mcConn.SetWriteDeadline(time.Now().Add(WriteTimeout))
	if _, err := mcConn.Write(payload); err != nil {
		c.removeMCConnection(connID)
	}
}

// 发送心跳包
func (c *MinecraftClient) sendHeartbeat() {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ticker.C:
			serverConn := c.serverConn.Load()
			if serverConn != nil && c.isConnected.Load() {
				// 发送心跳包（空数据包）
				heartbeat := make([]byte, 8)
				binary.BigEndian.PutUint32(heartbeat[:4], 4)
				binary.BigEndian.PutUint32(heartbeat[4:8], 0)
				
				(*serverConn).SetWriteDeadline(time.Now().Add(WriteTimeout))
				(*serverConn).Write(heartbeat)
			}
		case <-c.ctx.Done():
			return
		}
	}
}

// 处理服务器连接
func (c *MinecraftClient) handleServerConnection(serverConn net.Conn) error {
	defer func() {
		serverConn.Close()
		c.serverConn.Store(nil)
		c.isConnected.Store(false)
		c.cleanupMCConnections()
	}()
	
	// 初始化缓冲区
	buffer := make([]byte, 0, 65536)
	readBuf := make([]byte, BufferSize)
	
	for {
		select {
		case <-c.ctx.Done():
			return nil
		default:
		}
		
		// 读取服务器数据
		serverConn.SetReadDeadline(time.Now().Add(ReadTimeout))
		n, err := serverConn.Read(readBuf)
		if err != nil {
			return fmt.Errorf("服务器连接错误: %v", err)
		}
		
		// 处理数据缓冲
		buffer = append(buffer, readBuf[:n]...)
		
		// 处理完整消息
		for len(buffer) >= 4 {
			msgLen := binary.BigEndian.Uint32(buffer[:4])
			
			if msgLen > MaxMessageSize {
				return fmt.Errorf("消息长度超限: %d bytes", msgLen)
			}
			
			if uint32(len(buffer)) >= 4+msgLen {
				message := make([]byte, msgLen)
				copy(message, buffer[4:4+msgLen])
				buffer = buffer[4+msgLen:]
				
				c.handleServerData(message)
			} else {
				break
			}
		}
	}
}

// 清理MC连接
func (c *MinecraftClient) cleanupMCConnections() {
	c.mcConnections.Range(func(key, value interface{}) bool {
		if connID, ok := key.(uint32); ok {
			c.removeMCConnection(connID)
		}
		return true
	})
}

// 连接到服务器
func (c *MinecraftClient) connectToServer() error {
	if c.clientPort == 0 {
		return fmt.Errorf("未分配客户端连接端口")
	}
	
	// 建立服务器连接
	serverConn, err := net.DialTimeout("tcp", 
		fmt.Sprintf("%s:%d", c.serverHost, c.clientPort), 10*time.Second)
	if err != nil {
		return fmt.Errorf("连接失败: %v", err)
	}
	
	// 存储连接信息
	c.serverConn.Store(&serverConn)
	c.isConnected.Store(true)
	fmt.Fprintf(c.logFile, "已连接到代理服务器端口 %d\n", c.clientPort)
	c.logFile.Sync()
	
	return c.handleServerConnection(serverConn)
}

// 运行客户端
func (c *MinecraftClient) Run() {
	// 请求端口分配
	allocation, err := c.requestPortAllocation()
	if err != nil {
		fmt.Fprintf(c.logFile, "端口分配失败: %v\n", err)
		c.logFile.Sync()
		return
	}
	
	if !allocation.Success {
		fmt.Fprintf(c.logFile, "端口分配失败: %s\n", allocation.Message)
		c.logFile.Sync()
		return
	}
	
	// 保存端口信息
	c.clientPort = allocation.ClientPort
	c.publicPort = allocation.PublicPort
	
	// 显示分配结果
	fmt.Fprintf(c.logFile, "端口分配成功！\n")
	fmt.Fprintf(c.logFile, "外网访问地址: %s:%d\n", c.serverHost, c.publicPort)
	fmt.Fprintf(c.logFile, "请让其他玩家连接到: %s:%d\n", c.serverHost, c.publicPort)
	c.logFile.Sync()
	
	// 启动心跳
	go c.sendHeartbeat()
	
	// 连接重试循环
	attempts := uint32(0)
	
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}
		
		// 重连提示
		if attempts > 0 {
			c.stats.totalReconnects.Add(1)
			fmt.Fprintf(c.logFile, "重连尝试 %d/%d...\n", attempts, MaxReconnectAttempts)
			c.logFile.Sync()
		}
		
		// 连接到服务器
		err := c.connectToServer()
		if err != nil {
			fmt.Fprintf(c.logFile, "连接错误: %v\n", err)
			c.logFile.Sync()
		}
		
		// 重连次数检查
		attempts++
		if attempts >= MaxReconnectAttempts {
			fmt.Fprintf(c.logFile, "达到最大重连次数，退出\n")
			c.logFile.Sync()
			return
		}
		
		// 等待重连间隔
		select {
		case <-c.ctx.Done():
			return
		case <-time.After(ReconnectInterval):
		}
	}
}

// 关闭客户端
func (c *MinecraftClient) Shutdown() {
	c.cancel()
	
	// 关闭服务器连接
	if serverConn := c.serverConn.Load(); serverConn != nil {
		(*serverConn).Close()
	}
	
	// 清理MC连接
	c.cleanupMCConnections()
	
	// 等待所有goroutine结束
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	
	// 关闭日志文件
	if c.logFile != nil {
		c.logFile.Close()
	}
}


func readPortFromFile(filename string) (int, error) {
    file, err := os.Open(filename)
    if err != nil {
        return 0, fmt.Errorf("无法打开文件 %s: %v", filename, err)
    }
    defer file.Close()

    scanner := bufio.NewScanner(file)
    if !scanner.Scan() {
        return 0, fmt.Errorf("文件 %s 为空", filename)
    }

    portStr := scanner.Text()
    port, err := strconv.Atoi(portStr)
    if err != nil {
        return 0, fmt.Errorf("无效的端口号: %v", err)
    }

    return port, nil
}


    

///////////////////////////////////////////////////////////////////////////////
// 主函数
///////////////////////////////////////////////////////////////////////////////

func main() {
    // 配置参数
    SERVER_HOST := "8.136.2.237"                        // 代理服务器地址
    SERVER_PORT := 8888                                 // 端口分配服务端口
    MC_HOST := "127.0.0.1"                              // 本地MC服务器地址
    
    // 从1.txt读取MC端口
    MC_PORT, err := readPortFromFile("port.txt")
    if err != nil {
		logFile, _ := os.Create("app.log")
        fmt.Fprintf(logFile, "读取端口失败，使用默认端口 25565: %v\n", err)
		logFile.Close()
        MC_PORT = 25565
    }

	logFile, _ := os.Create("app.log")
    fmt.Fprintf(logFile, "客户端启动中...\n")
    fmt.Fprintf(logFile, "使用MC端口: %d\n", MC_PORT)
	logFile.Close()
	
	// 创建客户端
	client := NewMinecraftClient(SERVER_HOST, SERVER_PORT, MC_HOST, MC_PORT)
	
	// 处理中断信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	go func() {
		<-sigChan
		client.Shutdown()
		os.Exit(0)
	}()
	
	// 运行客户端
	client.Run()
}
