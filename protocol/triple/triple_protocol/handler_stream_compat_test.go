/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package triple_protocol

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

import (
	"github.com/dubbogo/grpc-go/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compatStreamConn overrides Send so the adapter's error propagation can be
// verified without involving a real HTTP transport.
type compatStreamConn struct {
	*mockHandlerConn
	sendErr error
}

func (c *compatStreamConn) Send(any) error {
	c.sendCalls++
	return c.sendErr
}

func TestCompatHandlerStreamMetadata(t *testing.T) {
	t.Parallel()
	conn := newMockHandlerConn()
	stream := &compatHandlerStream{ctx: context.Background(), conn: conn}

	md := metadata.MD{
		"x-custom": []string{"one", "two"},
		"x-empty":  nil,
	}
	require.NoError(t, stream.SetHeader(md))
	assert.Equal(t, []string{"one", "two"}, conn.ResponseHeader().Values("X-Custom"))
	assert.Empty(t, conn.ResponseHeader().Values("X-Empty"))

	require.NoError(t, stream.SendHeader(metadata.MD{"x-immediate": []string{"yes"}}))
	assert.Equal(t, "yes", conn.ResponseHeader().Get("X-Immediate"))
	assert.Equal(t, 1, conn.sendCalls)

	stream.SetTrailer(metadata.MD{"x-trailer": []string{"done"}})
	assert.Equal(t, "done", conn.ResponseTrailer().Get("X-Trailer"))

	// The adapter copies values, so later caller mutation cannot rewrite the
	// transport's buffered response metadata.
	md["x-custom"][0] = "changed"
	assert.Equal(t, "one", conn.ResponseHeader().Values("X-Custom")[0])
}

func TestCompatHandlerStreamSendHeaderPropagatesError(t *testing.T) {
	t.Parallel()
	sendErr := errors.New("send headers")
	conn := &compatStreamConn{mockHandlerConn: newMockHandlerConn(), sendErr: sendErr}
	stream := &compatHandlerStream{conn: conn}

	err := stream.SendHeader(metadata.MD{"x-immediate": []string{"yes"}})
	assert.ErrorIs(t, err, sendErr)
	assert.Equal(t, "yes", conn.ResponseHeader().Get("X-Immediate"))
}

func TestStreamingHandlersExposeOutgoingConnection(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		run  func(context.Context, StreamingHandlerConn) error
	}{
		{
			name: "client",
			run: generateClientStreamHandlerFunc(
				"test.Client",
				func(ctx context.Context, _ *ClientStream) (*Response, error) {
					if err := SetHeader(ctx, mapToHTTPHeader("client")); err != nil {
						return nil, err
					}
					return NewResponse(struct{}{}), nil
				},
				nil,
			),
		},
		{
			name: "server",
			run: generateServerStreamHandlerFunc(
				"test.Server",
				func() any { return &struct{}{} },
				func(ctx context.Context, _ *Request, _ *ServerStream) error {
					return SetHeader(ctx, mapToHTTPHeader("server"))
				},
				nil,
			),
		},
		{
			name: "bidi",
			run: generateBidiStreamHandlerFunc(
				"test.Bidi",
				func(ctx context.Context, _ *BidiStream) error {
					return SetHeader(ctx, mapToHTTPHeader("bidi"))
				},
				nil,
			),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := newMockHandlerConn()
			require.NoError(t, tt.run(context.Background(), conn))
			assert.Equal(t, tt.name, conn.ResponseHeader().Get("X-Handler"))
		})
	}
}

func mapToHTTPHeader(value string) http.Header {
	return http.Header{"X-Handler": {value}}
}
