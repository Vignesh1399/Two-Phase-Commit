package main

import (
	"context"
	"fmt"
	"log"
	"paxos/proto"
	"sync"

	"google.golang.org/protobuf/types/known/emptypb"
)

type ResponseListener struct {
	proto.UnimplementedClientListenerServer
	pendingMu sync.RWMutex
	pending   map[string]chan *proto.ClientReply // Key: "ClientID:Timestamp"
}

func NewResponseListener() *ResponseListener {
	return &ResponseListener{
		pending: make(map[string]chan *proto.ClientReply),
	}
}

func (l *ResponseListener) Reply(ctx context.Context, reply *proto.ClientReply) (*emptypb.Empty, error) {
	key := fmt.Sprintf("%s:%d", reply.GetClientId(), reply.GetTimestamp())

	l.pendingMu.RLock()
	ch, ok := l.pending[key]
	l.pendingMu.RUnlock()

	if ok {
		select {
		case ch <- reply:
		default:
		}
	} else {
		log.Printf("Received reply for unknown request: %s", key)
	}
	return &emptypb.Empty{}, nil
}

func (l *ResponseListener) Register(clientId string, timestamp int64) chan *proto.ClientReply {
	key := fmt.Sprintf("%s:%d", clientId, timestamp)
	ch := make(chan *proto.ClientReply, 1)
	l.pendingMu.Lock()
	l.pending[key] = ch
	l.pendingMu.Unlock()
	return ch
}

func (l *ResponseListener) Deregister(clientId string, timestamp int64) {
	key := fmt.Sprintf("%s:%d", clientId, timestamp)
	l.pendingMu.Lock()
	delete(l.pending, key)
	l.pendingMu.Unlock()
}
