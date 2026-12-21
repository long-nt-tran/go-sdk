// Copyright 2026 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.

// This file adds task notifications on subscriptions/listen, as the MCP tasks
// extension (SEP-2663) defines them. It is a local change to the SDK.

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// notificationTasks is the task status notification of the tasks extension.
const notificationTasks = "notifications/tasks"

// TaskSubscription is a subscriptions/listen request that names tasks.
type TaskSubscription struct {
	// Session is the session of the listen stream.
	Session *ServerSession
	// ListenID identifies the listen stream. Pass it to
	// [ServerSession.NotifyTaskStatus].
	ListenID jsonrpc.ID
	// TaskIDs are the task IDs that the client asked for.
	TaskIDs []string
	// Meta is the _meta of the listen request.
	Meta Meta
}

// TaskStatusNotificationParams are the params of "notifications/tasks". Task
// is the JSON object of the task, with the same fields as a tasks/get result.
// The params are that object plus _meta.
type TaskStatusNotificationParams struct {
	Meta `json:"_meta,omitempty"`
	// Task is a JSON object.
	Task json.RawMessage `json:"-"`
}

func (x *TaskStatusNotificationParams) isParams()   {}
func (x *TaskStatusNotificationParams) isNil() bool { return x == nil }

// MarshalJSON writes the fields of Task and _meta as one object.
func (x *TaskStatusNotificationParams) MarshalJSON() ([]byte, error) {
	fields := map[string]json.RawMessage{}
	if len(x.Task) > 0 {
		if err := json.Unmarshal(x.Task, &fields); err != nil {
			return nil, err
		}
	}
	if len(x.Meta) > 0 {
		meta, err := json.Marshal(x.Meta)
		if err != nil {
			return nil, err
		}
		fields["_meta"] = meta
	}
	return json.Marshal(fields)
}

// UnmarshalJSON reads _meta and keeps the whole object in Task.
func (x *TaskStatusNotificationParams) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("null")) {
		return errors.New("notifications/tasks params must be an object")
	}
	var meta struct {
		Meta Meta `json:"_meta"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return err
	}
	x.Meta = meta.Meta
	x.Task = append(json.RawMessage(nil), data...)
	return nil
}

// TaskStatusNotificationRequest is a "notifications/tasks" notification that
// a client receives.
type TaskStatusNotificationRequest = ClientRequest[*TaskStatusNotificationParams]

// NotifyTaskStatus sends params as "notifications/tasks" on the
// subscriptions/listen stream listenID of this session. The params get the
// subscription ID in _meta, so the client can match the notification to its
// listen.
func (ss *ServerSession) NotifyTaskStatus(ctx context.Context, listenID jsonrpc.ID, params *TaskStatusNotificationParams) error {
	return ss.notifyListens(ctx, notificationTasks, []jsonrpc.ID{listenID}, func() Params {
		p := *params
		p.Meta = maps.Clone(params.Meta)
		return &p
	})
}

// SubscriptionsListen sends subscriptions/listen with params and blocks until
// the server ends the stream or ctx ends. Notifications on the stream go to the
// handlers in [ClientOptions].
func (cs *ClientSession) SubscriptionsListen(ctx context.Context, params *SubscriptionsListenParams) error {
	return cs.subscriptionsListen(ctx, params)
}

func (c *Client) callTaskStatusHandler(ctx context.Context, req *TaskStatusNotificationRequest) (Result, error) {
	if h := c.opts.TaskStatusHandler; h != nil {
		h(ctx, req)
	}
	return nil, nil
}
