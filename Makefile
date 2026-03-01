build-chat:
	@go build -o bin/chat ./...
	@chmod +x ./bin/chat

chat: build-chat 
	@./bin/chat

test-chat:
	@go clean -testcache
	@go test -v ./...

test-chat-race:
	@go clean -testcache
	@go test -race -v ./...