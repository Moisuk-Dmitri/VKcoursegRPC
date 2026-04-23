package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	sync "sync"
	"time"

	"google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	status "google.golang.org/grpc/status"
)

func main() {
	println("usage: make test")
}

type Microservice struct {
	UnimplementedAdminServer
	UnimplementedBizServer

	acl map[string][]string

	logMu       sync.RWMutex
	subscribers map[int]chan *Event
	nextId      int

	statMu     sync.Mutex
	byConsumer map[string]uint64
	byMethod   map[string]uint64
}

func StartMyMicroservice(ctx context.Context, listenAddr, ACLData string) error {
	acl := make(map[string][]string)
	if err := json.Unmarshal([]byte(ACLData), &acl); err != nil {
		return err
	}

	m := &Microservice{
		acl:         acl,
		subscribers: make(map[int]chan *Event),
		byMethod:    make(map[string]uint64),
		byConsumer:  make(map[string]uint64),
	}

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(m.unaryInterceptor),
		grpc.StreamInterceptor(m.streamInterceptor),
	)

	RegisterBizServer(grpcServer, m)
	RegisterAdminServer(grpcServer, m)

	go func() {
		<-ctx.Done()
		grpcServer.GracefulStop()
	}()

	go grpcServer.Serve(listener)
	return nil
}

func (m *Microservice) unaryInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	consumer, err := extractConsumer(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "missing consumer")
	}

	if !m.isAllowed(consumer, info.FullMethod) {
		return nil, status.Error(codes.Unauthenticated, "access denied")
	}

	host := extractHost(ctx)

	event := &Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer,
		Method:    info.FullMethod,
		Host:      host,
	}

	m.broadcast(event)
	m.addStat(consumer, info.FullMethod)

	return handler(ctx, req)
}

func (m *Microservice) streamInterceptor(
	srv interface{},
	stream grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	consumer, err := extractConsumer(stream.Context())
	if err != nil {
		return status.Error(codes.Unauthenticated, "missing consumer")
	}

	if !m.isAllowed(consumer, info.FullMethod) {
		return status.Error(codes.Unauthenticated, "access denied")
	}

	host := extractHost(stream.Context())

	event := &Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer,
		Method:    info.FullMethod,
		Host:      host,
	}

	m.broadcast(event)
	m.addStat(consumer, info.FullMethod)

	return handler(srv, stream)
}

func extractConsumer(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", errors.New("no metadata")
	}

	values := md.Get("consumer")
	if len(values) == 0 || values[0] == "" {
		return "", errors.New("consumer not found")
	}

	return values[0], nil
}

func extractHost(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return ""
	}
	return p.Addr.String()
}

func (m *Microservice) isAllowed(consumer, method string) bool {
	methods, ok := m.acl[consumer]
	if !ok {
		return false
	}

	for _, allowed := range methods {
		if allowed == method {
			return true
		}

		if strings.HasSuffix(allowed, "*") {
			prefix := strings.TrimSuffix(allowed, "*")
			if strings.HasPrefix(method, prefix) {
				return true
			}
		}
	}

	return false
}

func (m *Microservice) addStat(consumer, method string) {
	m.statMu.Lock()
	defer m.statMu.Unlock()

	m.byMethod[method]++
	m.byConsumer[consumer]++
}

func (m *Microservice) Check(ctx context.Context, nothing *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (m *Microservice) Add(ctx context.Context, nothing *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (m *Microservice) Test(ctx context.Context, nothing *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (m *Microservice) Logging(nothing *Nothing, stream Admin_LoggingServer) error {
	id, ch := m.subscribe()
	defer m.unsubscribe(id)

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case event, ok := <-ch:
			if !ok {
				return errors.New("event reading failure")
			}
			if err := stream.Send(event); err != nil {
				return err
			}
		}
	}
}

func (m *Microservice) subscribe() (int, chan *Event) {
	m.logMu.Lock()
	defer m.logMu.Unlock()

	ch := make(chan *Event, 10)
	id := m.nextId
	m.nextId++

	m.subscribers[id] = ch

	return id, ch
}

func (m *Microservice) unsubscribe(id int) {
	m.logMu.Lock()
	defer m.logMu.Unlock()

	ch, ok := m.subscribers[id]
	if ok {
		close(ch)
		delete(m.subscribers, id)
	}
}

func (m *Microservice) broadcast(event *Event) {
	m.logMu.RLock()
	defer m.logMu.RUnlock()

	for _, subscriber := range m.subscribers {
		subscriber <- event
	}
}

func (m *Microservice) Statistics(interval *StatInterval, stream Admin_StatisticsServer) error {
	seconds := interval.GetIntervalSeconds()

	m.statMu.Lock()
	lastByMethod := make(map[string]uint64, len(m.byMethod))
	for k, v := range m.byMethod {
		lastByMethod[k] = v
	}

	lastByConsumer := make(map[string]uint64, len(m.byConsumer))
	for k, v := range m.byConsumer {
		lastByConsumer[k] = v
	}
	m.statMu.Unlock()

	ticker := time.NewTicker(time.Duration(seconds) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stream.Context().Done():
			return nil

		case <-ticker.C:
			m.statMu.Lock()

			currentByMethod := make(map[string]uint64, len(m.byMethod))
			for k, v := range m.byMethod {
				currentByMethod[k] = v
			}

			currentByConsumer := make(map[string]uint64, len(m.byConsumer))
			for k, v := range m.byConsumer {
				currentByConsumer[k] = v
			}

			m.statMu.Unlock()

			deltaByMethod := make(map[string]uint64)
			for k, cur := range currentByMethod {
				prev := lastByMethod[k]
				if cur > prev {
					deltaByMethod[k] = cur - prev
				}
			}

			deltaByConsumer := make(map[string]uint64)
			for k, cur := range currentByConsumer {
				prev := lastByConsumer[k]
				if cur > prev {
					deltaByConsumer[k] = cur - prev
				}
			}

			stat := &Stat{
				Timestamp:  time.Now().Unix(),
				ByMethod:   deltaByMethod,
				ByConsumer: deltaByConsumer,
			}

			if err := stream.Send(stat); err != nil {
				return err
			}

			lastByMethod = currentByMethod
			lastByConsumer = currentByConsumer
		}
	}
}
