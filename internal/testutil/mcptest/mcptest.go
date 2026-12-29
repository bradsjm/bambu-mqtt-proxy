// Package mcptest connects real MCP SDK clients to servers in tests.
package mcptest

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Connect connects a new client session to server over in-memory
// transports. Test cleanup closes the client session, then the server
// session.
func Connect(t testing.TB, ctx context.Context, server *mcp.Server) *mcp.ClientSession {
	t.Helper()
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	t.Cleanup(func() { serverSession.Close() })
	clientSession, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { clientSession.Close() })
	return clientSession
}

// CheckError validates the output schema and text fallback skipped by the SDK on errors.
func CheckError(t testing.TB, c *mcp.ClientSession, name string, res *mcp.CallToolResult) {
	t.Helper()
	if !res.IsError || len(res.Content) != 1 {
		t.Fatalf("%s: expected an error with one text block, got %+v", name, res)
	}
	block, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("%s: expected error text, got %T", name, res.Content[0])
	}
	var fallback any
	if err := json.Unmarshal([]byte(block.Text), &fallback); err != nil {
		t.Fatalf("%s: invalid JSON fallback: %v", name, err)
	}
	structured := Decode[any](t, res)
	if !reflect.DeepEqual(fallback, structured) {
		t.Fatalf("%s: error text %q differs from structured content %+v", name, block.Text, structured)
	}
	for tool, err := range c.Tools(t.Context(), nil) {
		if err != nil {
			t.Fatal(err)
		}
		if tool.Name != name {
			continue
		}
		raw, err := json.Marshal(tool.OutputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var schema *jsonschema.Schema
		if err := json.Unmarshal(raw, &schema); err != nil || schema == nil {
			t.Fatalf("%s: invalid output schema %s", name, raw)
		}
		resolved, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := resolved.Validate(structured); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return
	}
	t.Fatalf("missing tool %s", name)
}

// Decode reads the structured content of res into T.
func Decode[T any](t testing.TB, res *mcp.CallToolResult) T {
	t.Helper()
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode structured content %s: %v", raw, err)
	}
	return out
}
