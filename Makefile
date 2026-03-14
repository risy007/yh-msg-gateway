.PHONY: build clean run

# 可执行文件名
BINARY_NAME=yh-msgw

# 构建命令
build:
	go build -o $(BINARY_NAME) .

# 清理构建产物
clean:
	rm -f $(BINARY_NAME)

# 运行（先构建再运行）
run: build
	./$(BINARY_NAME)

# 开发模式运行（带热重载，需要安装 air）
dev:
	air

# 安装依赖
mod:
	go mod tidy

# 测试
test:
	go test -v ./...
