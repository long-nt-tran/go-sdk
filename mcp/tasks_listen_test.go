// Copyright 2026 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.

package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

// TestSubscriptionsListen_Tasks checks that a listen with task IDs gets the
// accepted IDs in the acknowledgement, then the task status that the server
// sends after ready.
func TestSubscriptionsListen_Tasks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		connect func(t *testing.T, s *Server) Transport
	}{
		{"InMemory", func(t *testing.T, s *Server) Transport {
			ct, st := NewInMemoryTransports()
			ss, err := s.Connect(context.Background(), st, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ss.Close() })
			return ct
		}},
		{"Streamable", func(t *testing.T, s *Server) Transport {
			handler := NewStreamableHTTPHandler(func(*http.Request) *Server { return s }, &StreamableHTTPOptions{Stateless: true})
			httpServer := httptest.NewServer(handler)
			t.Cleanup(httpServer.Close)
			return &StreamableClientTransport{Endpoint: httpServer.URL}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			server := NewServer(testImpl, &ServerOptions{
				SubscribeTasksHandler: func(_ context.Context, sub *TaskSubscription) ([]string, func(), error) {
					// Accept only "a". Send its status after the acknowledgement.
					ready := func() {
						task, _ := json.Marshal(map[string]any{"taskId": "a", "status": "completed"})
						if err := sub.Session.NotifyTaskStatus(ctx, sub.ListenID, &TaskStatusNotificationParams{Task: task}); err != nil {
							t.Errorf("NotifyTaskStatus: %v", err)
						}
					}
					return []string{"a"}, ready, nil
				},
			})

			acks := make(chan []string, 1)
			statuses := make(chan map[string]any, 1)
			client := NewClient(testImpl, &ClientOptions{
				TaskStatusHandler: func(_ context.Context, req *TaskStatusNotificationRequest) {
					var task map[string]any
					if err := json.Unmarshal(req.Params.Task, &task); err != nil {
						t.Errorf("decode task: %v", err)
					}
					statuses <- task
				},
			})
			client.AddReceivingMiddleware(func(next MethodHandler) MethodHandler {
				return func(ctx context.Context, method string, req Request) (Result, error) {
					if cr, ok := req.(*ClientRequest[*SubscriptionsAcknowledgedParams]); ok && method == notificationSubscriptionsAck {
						acks <- cr.Params.Notifications.TaskIDs
					}
					return next(ctx, method, req)
				}
			})
			cs, err := client.Connect(ctx, tc.connect(t, server), &ClientSessionOptions{ProtocolVersion: protocolVersion20260728})
			if err != nil {
				t.Fatal(err)
			}
			defer cs.Close()

			listenCtx, stopListen := context.WithCancel(ctx)
			listenDone := make(chan error, 1)
			go func() {
				listenDone <- cs.SubscriptionsListen(listenCtx, &SubscriptionsListenParams{
					Notifications: &NotificationSubscriptions{TaskIDs: []string{"a", "b"}},
				})
			}()

			select {
			case got := <-acks:
				if !slices.Equal(got, []string{"a"}) {
					t.Fatalf("acknowledged task IDs = %v, want [a]", got)
				}
			case <-ctx.Done():
				t.Fatal("no acknowledgement")
			}
			select {
			case task := <-statuses:
				if task["taskId"] != "a" || task["status"] != "completed" {
					t.Fatalf("task = %v", task)
				}
				meta, _ := task["_meta"].(map[string]any)
				if meta[MetaKeySubscriptionID] == nil {
					t.Fatalf("task _meta has no subscription ID: %v", task)
				}
			case <-ctx.Done():
				t.Fatal("no task status")
			}
			stopListen()
			<-listenDone
		})
	}
}
