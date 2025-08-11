# neiwang-chuantou
一个使用Go实现的内网穿透
# 内网穿透工具文档

这是一个用于Minecraft服务器的内网穿透工具，包含服务端和客户端两个部分。

## 项目结构

- `server/main.go` - 服务端程序
- `client/main.go` - 客户端程序

## 工作原理

该工具通过建立一个中继服务器来实现内网Minecraft服务器的外网访问。主要流程如下：

1. 客户端连接到服务端的端口分配服务（默认8888端口）
2. 服务端为客户端分配两个端口：一个用于客户端连接，一个用于外网访问
3. 客户端连接到分配的客户端端口，建立与服务端的稳定连接
4. 服务端监听公网端口，接收外部玩家的连接请求
5. 服务端在客户端和外部玩家之间转发数据，实现内网穿透

## 服务端 (server/main.go)

### 主要功能

- 端口分配和管理
- 会话管理
- 数据转发
- 心跳检测和超时处理

### 配置参数

```go
const (
    MaxMessageSize     = 1024 * 1024     // 最大消息大小 1MB
    ReadTimeout        = 30 * time.Second // 读取超时时间
    WriteTimeout       = 10 * time.Second // 写入超时时间
    BufferSize         = 8192            // 缓冲区大小
    AllocationPort     = 8888            // 端口分配服务端口
    MinPort            = 10000           // 最小分配端口
    MaxPort            = 20000           // 最大分配端口
    ClientTimeout      = 60 * time.Second // 客户端超时时间
    HeartbeatInterval  = 20 * time.Second // 心跳间隔时间
)
```

### 启动方式

```bash
go run server/main.go
```

服务端启动后会监听8888端口等待客户端的端口分配请求。

## 客户端 (client/main.go)

### 主要功能

- 请求端口分配
- 连接本地Minecraft服务器
- 与服务端保持稳定连接
- 在本地Minecraft服务器和服务端之间转发数据

### 配置参数

在[main](file://c:\Users\39393\Desktop\完美项目\内网穿透\服务器端.go#L585-L633)函数中配置:

```go
SERVER_HOST := "8.136.2.237"  // 代理服务器地址
SERVER_PORT := 8888           // 端口分配服务端口
MC_HOST := "127.0.0.1"        // 本地MC服务器地址
```

Minecraft服务器端口从[port.txt](file://c:\Users\39393\Desktop\完美项目\内网穿透\cmd\port.txt)文件中读取，如果读取失败则默认使用25565端口。

### 启动方式

1. 确保[port.txt](file://c:\Users\39393\Desktop\完美项目\内网穿透\cmd\port.txt)文件中包含本地Minecraft服务器端口号
2. 运行客户端：

```bash
go run client/main.go
```

## 使用流程

1. 启动服务端程序
2. 启动客户端程序
3. 客户端会自动连接服务端并获取端口分配
4. 客户端显示外网访问地址，其他玩家可连接到该地址
5. 客户端连接本地Minecraft服务器并转发数据

## 特性

- 支持多个客户端同时连接
- 自动重连机制
- 心跳检测保持连接
- 连接超时自动清理
- 实时数据转发
- 详细的日志记录

## 注意事项

- 确保服务端的端口范围(MinPort-MaxPort)在防火墙中开放
- 客户端需要能够访问服务端的AllocationPort(默认8888)和分配的客户端端口
- 外部玩家需要能够访问服务端的公网端口
- 建议在稳定的网络环境中运行服务端
