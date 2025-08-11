// server/main.go - 多用户内网穿透服务端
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
)

///////////////////////////////////////////////////////////////////////////////
// 常量定义
///////////////////////////////////////////////////////////////////////////////

const (
	MaxMessageSize     = 1024 * 1024                    // 最大消息大小 1MB
	ReadTimeout        = 30 * time.Second               // 读取超时时间
	WriteTimeout       = 10 * time.Second               // 写入超时时间
	BufferSize         = 8192                           // 缓冲区大小
	AllocationPort     = 8888                           // 端口分配服务端口
	MinPort            = 10000                          // 最小分配端口
	MaxPort            = 20000                          // 最大分配端口
	ClientTimeout      = 60 * time.Second               // 客户端超时时间
	HeartbeatInterval  = 20 * time.Second               // 心跳间隔时间
)

///////////////////////////////////////////////////////////////////////////////
// 类型定义
///////////////////////////////////////////////////////////////////////////////

// 消息类型定义
type MessageType uint8

const (
	MsgPortRequest  MessageType = 1                     // 端口分配请求
	MsgPortResponse MessageType = 2                     // 端口分配响应
	MsgHeartbeat    MessageType = 3                     // 心跳消息
	MsgData         MessageType = 4                     // 数据传输
	MsgClose        MessageType = 5                     // 关闭连接
)

// 端口分配响应结构
type PortAllocation struct {
	ClientPort int    `json:"client_port"`            // 客户端连接端口
	PublicPort int    `json:"public_port"`            // 外网访问端口
	Message    string `json:"message"`                // 响应消息
	Success    bool   `json:"success"`                // 是否成功
}

// 客户端会话信息
type ClientSession struct {
	ID              string                            // 会话唯一标识
	ClientPort      int                               // 客户端连接端口
	PublicPort      int                               // 外网访问端口
	ClientConn      net.Conn                          // 客户端连接
	MCConnections   sync.Map                          // MC连接映射表
	ConnCounter     atomic.Uint32                     // 连接计数器
	LastHeartbeat   time.Time                         // 最后心跳时间
	CreatedAt       time.Time                         // 会话创建时间
	Stats           SessionStats                      // 会话统计信息
	mutex           sync.RWMutex                      // 读写锁
}

// 会话统计信息
type SessionStats struct {
	TotalConnections atomic.Uint64                    // 总连接数
	ActiveMCConns    atomic.Uint32                    // 活跃MC连接数
	BytesTransferred atomic.Uint64                    // 传输字节数
}

// Minecraft代理服务器
type MinecraftProxyServer struct {
	sessions         sync.Map                         // 会话映射表
	portManager      *PortManager                     // 端口管理器
	ctx              context.Context                  // 上下文
	cancel           context.CancelFunc               // 取消函数
	wg               sync.WaitGroup                   // 等待组
	stats            ServerStats                      // 服务器统计信息
}

// 服务器统计信息
type ServerStats struct {
	TotalSessions    atomic.Uint64                    // 总会话数
	ActiveSessions   atomic.Uint32                    // 活跃会话数
	TotalConnections atomic.Uint64                    // 总连接数
	BytesTransferred atomic.Uint64                    // 传输字节数
}

// 端口管理器
type PortManager struct {
	allocatedPorts   sync.Map                         // 已分配端口映射
	clientListeners  sync.Map                         // 客户端监听器映射
	publicListeners  sync.Map                         // 公网监听器映射
	mutex            sync.RWMutex                     // 读写锁
}

///////////////////////////////////////////////////////////////////////////////
// 端口管理器方法
///////////////////////////////////////////////////////////////////////////////

// 创建新的端口管理器
func NewPortManager() *PortManager {
	return &PortManager{}
}

// 分配端口
func (pm *PortManager) AllocatePort() (clientPort, publicPort int) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	
	// 分配客户端连接端口
	for port := MinPort; port <= MaxPort; port++ {
		if _, exists := pm.allocatedPorts.Load(port); !exists {
			pm.allocatedPorts.Store(port, true)
			clientPort = port
			break
		}
	}
	
	// 分配外网访问端口
	for port := MinPort; port <= MaxPort; port++ {
		if port != clientPort {
			if _, exists := pm.allocatedPorts.Load(port); !exists {
				pm.allocatedPorts.Store(port, true)
				publicPort = port
				break
			}
		}
	}
	
	// 分配失败处理
	if clientPort == 0 || publicPort == 0 {
		if clientPort != 0 {
			pm.allocatedPorts.Delete(clientPort)
		}
		if publicPort != 0 {
			pm.allocatedPorts.Delete(publicPort)
		}
		return 0, 0
	}
	
	return clientPort, publicPort
}

// 释放端口
func (pm *PortManager) ReleasePort(clientPort, publicPort int) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	
	// 删除端口记录
	pm.allocatedPorts.Delete(clientPort)
	pm.allocatedPorts.Delete(publicPort)
	
	// 关闭客户端监听器
	if listener, exists := pm.clientListeners.LoadAndDelete(clientPort); exists {
		listener.(net.Listener).Close()
	}
	
	// 关闭公网监听器
	if listener, exists := pm.publicListeners.LoadAndDelete(publicPort); exists {
		listener.(net.Listener).Close()
	}
}

///////////////////////////////////////////////////////////////////////////////
// 代理服务器方法
///////////////////////////////////////////////////////////////////////////////

// 创建新的Minecraft代理服务器
func NewMinecraftProxyServer() *MinecraftProxyServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &MinecraftProxyServer{
		portManager: NewPortManager(),
		ctx:         ctx,
		cancel:      cancel,
	}
}

// 生成会话ID
func (s *MinecraftProxyServer) generateSessionID() string {
	return fmt.Sprintf("session_%d_%d", time.Now().Unix(), time.Now().Nanosecond())
}

// 处理端口分配请求
func (s *MinecraftProxyServer) handlePortAllocation(conn net.Conn) {
	defer conn.Close()
	
	// 分配端口
	clientPort, publicPort := s.portManager.AllocatePort()
	if clientPort == 0 || publicPort == 0 {
		response := PortAllocation{
			Success: false,
			Message: "没有可用端口，请稍后重试",
		}
		s.sendAllocationResponse(conn, response)
		return
	}
	
	// 创建会话
	sessionID := s.generateSessionID()
	session := &ClientSession{
		ID:            sessionID,
		ClientPort:    clientPort,
		PublicPort:    publicPort,
		LastHeartbeat: time.Now(),
		CreatedAt:     time.Now(),
	}
	
	// 存储会话信息
	s.sessions.Store(sessionID, session)
	s.stats.TotalSessions.Add(1)
	s.stats.ActiveSessions.Add(1)
	
	// 启动监听器
	if err := s.startListeners(session); err != nil {
		s.portManager.ReleasePort(clientPort, publicPort)
		s.sessions.Delete(sessionID)
		s.stats.ActiveSessions.Add(^uint32(0))
		
		response := PortAllocation{
			Success: false,
			Message: fmt.Sprintf("启动监听器失败: %v", err),
		}
		s.sendAllocationResponse(conn, response)
		return
	}
	
	// 发送分配结果
	response := PortAllocation{
		ClientPort: clientPort,
		PublicPort: publicPort,
		Success:    true,
		Message:    fmt.Sprintf("端口分配成功！客户端连接端口: %d, 外网访问端口: %d", clientPort, publicPort),
	}
	
	s.sendAllocationResponse(conn, response)
	fmt.Printf("会话 %s 分配端口成功 - 客户端: %d, 外网: %d\n", 
		sessionID, clientPort, publicPort)
}

// 发送端口分配响应
func (s *MinecraftProxyServer) sendAllocationResponse(conn net.Conn, response PortAllocation) {
	data, _ := json.Marshal(response)
	message := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(message[:4], uint32(len(data)))
	copy(message[4:], data)
	
	conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
	conn.Write(message)
}

// 启动监听器
func (s *MinecraftProxyServer) startListeners(session *ClientSession) error {
	// 启动客户端监听器
	clientListener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", session.ClientPort))
	if err != nil {
		return fmt.Errorf("启动客户端监听器失败: %v", err)
	}
	
	// 启动外网监听器
	publicListener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", session.PublicPort))
	if err != nil {
		clientListener.Close()
		return fmt.Errorf("启动外网监听器失败: %v", err)
	}
	
	// 存储监听器
	s.portManager.clientListeners.Store(session.ClientPort, clientListener)
	s.portManager.publicListeners.Store(session.PublicPort, publicListener)
	
	// 启动客户端连接处理
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.handleClientListener(session, clientListener)
	}()
	
	// 启动外网连接处理
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.handlePublicListener(session, publicListener)
	}()
	
	return nil
}

// 处理客户端监听器
func (s *MinecraftProxyServer) handleClientListener(session *ClientSession, listener net.Listener) {
	defer listener.Close()
	
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		
		// 接受客户端连接
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		
		// 更新会话的客户端连接
		session.mutex.Lock()
		if session.ClientConn != nil {
			session.ClientConn.Close()
		}
		session.ClientConn = conn
		session.LastHeartbeat = time.Now()
		session.mutex.Unlock()
		
		fmt.Printf("客户端已连接到会话 %s (端口 %d)\n", session.ID, session.ClientPort)
		
		// 处理客户端连接
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleClientConnection(session, conn)
		}()
	}
}

// 处理公网监听器
func (s *MinecraftProxyServer) handlePublicListener(session *ClientSession, listener net.Listener) {
	defer listener.Close()
	
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		
		// 接受公网连接
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		
		// 存储连接信息
		connID := session.ConnCounter.Add(1)
		session.MCConnections.Store(connID, conn)
		session.Stats.TotalConnections.Add(1)
		session.Stats.ActiveMCConns.Add(1)
		
		// 处理公网连接
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handlePublicConnection(session, connID, conn)
		}()
	}
}

// 处理客户端连接
func (s *MinecraftProxyServer) handleClientConnection(session *ClientSession, clientConn net.Conn) {
	defer func() {
		session.mutex.Lock()
		session.ClientConn = nil
		session.mutex.Unlock()
		clientConn.Close()
	}()
	
	// 初始化缓冲区
	buffer := make([]byte, 0, 65536)
	readBuf := make([]byte, BufferSize)
	
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		
		// 读取客户端数据
		clientConn.SetReadDeadline(time.Now().Add(ReadTimeout))
		n, err := clientConn.Read(readBuf)
		if err != nil {
			return
		}
		
		// 更新心跳时间
		session.mutex.Lock()
		session.LastHeartbeat = time.Now()
		session.mutex.Unlock()
		
		// 处理数据缓冲
		buffer = append(buffer, readBuf[:n]...)
		
		// 处理完整消息
		for len(buffer) >= 4 {
			msgLen := binary.BigEndian.Uint32(buffer[:4])
			
			if msgLen > MaxMessageSize {
				return
			}
			
			if uint32(len(buffer)) >= 4+msgLen {
				message := make([]byte, msgLen)
				copy(message, buffer[4:4+msgLen])
				buffer = buffer[4+msgLen:]
				
				s.handleClientData(session, message)
			} else {
				break
			}
		}
	}
}

// 处理客户端数据
func (s *MinecraftProxyServer) handleClientData(session *ClientSession, data []byte) {
	if len(data) < 4 {
		return
	}
	
	// 解析连接ID和负载数据
	connID := binary.BigEndian.Uint32(data[:4])
	payload := data[4:]
	
	// 转发数据到MC连接
	if conn, exists := session.MCConnections.Load(connID); exists {
		if mcConn, ok := conn.(net.Conn); ok {
			mcConn.SetWriteDeadline(time.Now().Add(WriteTimeout))
			if _, err := mcConn.Write(payload); err != nil {
				s.removeMCConnection(session, connID)
			} else {
				session.Stats.BytesTransferred.Add(uint64(len(payload)))
			}
		}
	}
}

// 处理公网连接
func (s *MinecraftProxyServer) handlePublicConnection(session *ClientSession, connID uint32, mcConn net.Conn) {
	defer func() {
		s.removeMCConnection(session, connID)
	}()
	
	// 初始化读取缓冲区
	readBuf := make([]byte, BufferSize)
	
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		
		// 读取MC数据
		mcConn.SetReadDeadline(time.Now().Add(ReadTimeout))
		n, err := mcConn.Read(readBuf)
		if err != nil {
			return
		}
		
		// 获取客户端连接
		session.mutex.RLock()
		clientConn := session.ClientConn
		session.mutex.RUnlock()
		
		if clientConn == nil {
			return
		}
		
		// 构造转发消息
		message := make([]byte, 4+4+n)
		binary.BigEndian.PutUint32(message[:4], uint32(4+n))
		binary.BigEndian.PutUint32(message[4:8], connID)
		copy(message[8:], readBuf[:n])
		
		// 发送数据到客户端
		clientConn.SetWriteDeadline(time.Now().Add(WriteTimeout))
		if _, err := clientConn.Write(message); err != nil {
			return
		}
		
		session.Stats.BytesTransferred.Add(uint64(len(message)))
	}
}

// 移除MC连接
func (s *MinecraftProxyServer) removeMCConnection(session *ClientSession, connID uint32) {
	if conn, loaded := session.MCConnections.LoadAndDelete(connID); loaded {
		if mcConn, ok := conn.(net.Conn); ok {
			mcConn.Close()
		}
		session.Stats.ActiveMCConns.Add(^uint32(0))
	}
}

// 清理过期会话
func (s *MinecraftProxyServer) cleanupExpiredSessions() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for {
		select {
		case <-ticker.C:
			now := time.Now()
			
			s.sessions.Range(func(key, value interface{}) bool {
				sessionID := key.(string)
				session := value.(*ClientSession)
				
				session.mutex.RLock()
				isExpired := now.Sub(session.LastHeartbeat) > ClientTimeout
				session.mutex.RUnlock()
				
				if isExpired {
					s.removeSession(sessionID, session)
				}
				
				return true
			})
			
		case <-s.ctx.Done():
			return
		}
	}
}

// 移除会话
func (s *MinecraftProxyServer) removeSession(sessionID string, session *ClientSession) {
	s.sessions.Delete(sessionID)
	s.stats.ActiveSessions.Add(^uint32(0))
	
	// 关闭客户端连接
	session.mutex.Lock()
	if session.ClientConn != nil {
		session.ClientConn.Close()
		session.ClientConn = nil
	}
	session.mutex.Unlock()
	
	// 关闭所有MC连接
	session.MCConnections.Range(func(key, value interface{}) bool {
		if conn, ok := value.(net.Conn); ok {
			conn.Close()
		}
		return true
	})
	
	// 释放端口
	s.portManager.ReleasePort(session.ClientPort, session.PublicPort)
}

// 关闭服务器
func (s *MinecraftProxyServer) Shutdown() {
	s.cancel()
	
	// 清理所有会话
	s.sessions.Range(func(key, value interface{}) bool {
		sessionID := key.(string)
		session := value.(*ClientSession)
		s.removeSession(sessionID, session)
		return true
	})
	
	// 等待所有goroutine结束
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

///////////////////////////////////////////////////////////////////////////////
// 主函数
///////////////////////////////////////////////////////////////////////////////

func main() {
	server := NewMinecraftProxyServer()
	
	// 处理中断信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	go func() {
		<-sigChan
		server.Shutdown()
		os.Exit(0)
	}()
	
	// 启动会话清理
	go server.cleanupExpiredSessions()
	
	// 启动端口分配服务
	allocationListener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", AllocationPort))
	if err != nil {
		fmt.Printf("创建端口分配监听器失败: %v\n", err)
		return
	}
	defer allocationListener.Close()
	
	fmt.Printf("服务器启动成功！端口分配服务端口: %d\n", AllocationPort)
	
	// 接受端口分配请求
	for {
		select {
		case <-server.ctx.Done():
			return
		default:
		}
		
		conn, err := allocationListener.Accept()
		if err != nil {
			if server.ctx.Err() == nil {
				continue
			}
			continue
		}
		
		server.wg.Add(1)
		go func() {
			defer server.wg.Done()
			server.handlePortAllocation(conn)
		}()
	}
}
