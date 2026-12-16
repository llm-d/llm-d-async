package transform

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/llm-d/llm-d-async/pkg/plugins"
)

var _ ResponseTransform = (*fakeResponseTransform)(nil)

// fakeResponseTransform is a configurable ResponseTransform for tests.
type fakeResponseTransform struct {
	name         string
	handled      bool
	body         []byte
	contentType  string
	err          error
	transformLog *[]string
	gotInput     *ResponseInput
}

func (f *fakeResponseTransform) TypedName() plugins.TypedName {
	return plugins.TypedName{Type: "fake-response", Name: f.name}
}

func (f *fakeResponseTransform) TransformResponse(_ context.Context, in ResponseInput) ([]byte, string, bool, error) {
	if f.transformLog != nil {
		*f.transformLog = append(*f.transformLog, f.name)
	}
	if f.gotInput != nil {
		*f.gotInput = in
	}
	if f.err != nil {
		return nil, "", false, f.err
	}
	if !f.handled {
		return nil, "", false, nil
	}
	return f.body, f.contentType, true, nil
}

func TestChain_ApplyResponse_NilIsNoOp(t *testing.T) {
	var c *Chain
	if c.ResponseLen() != 0 {
		t.Errorf("nil chain ResponseLen = %d, want 0", c.ResponseLen())
	}
	body, contentType, handled, err := c.ApplyResponse(context.Background(), ResponseInput{Body: []byte(`{}`)})
	if handled || err != nil || body != nil || contentType != "" {
		t.Errorf("nil chain ApplyResponse = (%q,%q,%v,%v), want nil/\"\"/false/nil", body, contentType, handled, err)
	}
}

func TestChain_ApplyResponse_FirstHandledWinsAndShortCircuits(t *testing.T) {
	var log []string
	c := NewChainWithResponses(nil, []ResponseTransform{
		&fakeResponseTransform{name: "skip", transformLog: &log},
		&fakeResponseTransform{name: "win", handled: true, body: []byte("WIN"), contentType: "text/plain", transformLog: &log},
		&fakeResponseTransform{name: "never", handled: true, body: []byte("NEVER"), transformLog: &log},
	})
	body, contentType, handled, err := c.ApplyResponse(context.Background(), ResponseInput{Body: []byte(`{}`)})
	if err != nil || !handled {
		t.Fatalf("ApplyResponse = handled %v err %v, want handled true err nil", handled, err)
	}
	if string(body) != "WIN" {
		t.Errorf("ApplyResponse body = %q, want WIN", body)
	}
	if contentType != "text/plain" {
		t.Errorf("ApplyResponse contentType = %q, want text/plain", contentType)
	}
	want := []string{"skip", "win"}
	if len(log) != len(want) || log[0] != want[0] || log[1] != want[1] {
		t.Errorf("transform call order = %v, want %v (never should not run)", log, want)
	}
}

func TestChain_ApplyResponse_PassesResponseInput(t *testing.T) {
	want := ResponseInput{
		Body:        []byte(`{"original":true}`),
		ContentType: "application/json",
		StatusCode:  201,
		RequestURL:  "https://inference.example/v1/completions",
		Metadata:    map[string]string{"provider": "acme"},
	}
	var got ResponseInput
	c := NewChainWithResponses(nil, []ResponseTransform{
		&fakeResponseTransform{handled: true, body: []byte("rewritten"), gotInput: &got},
	})

	_, _, handled, err := c.ApplyResponse(context.Background(), want)
	if err != nil || !handled {
		t.Fatalf("ApplyResponse = handled %v err %v, want handled true err nil", handled, err)
	}
	if string(got.Body) != string(want.Body) {
		t.Errorf("plugin saw body %q, want %q", got.Body, want.Body)
	}
	if got.ContentType != want.ContentType {
		t.Errorf("plugin saw content type %q, want %q", got.ContentType, want.ContentType)
	}
	if got.StatusCode != want.StatusCode {
		t.Errorf("plugin saw status code %d, want %d", got.StatusCode, want.StatusCode)
	}
	if got.RequestURL != want.RequestURL {
		t.Errorf("plugin saw request URL %q, want %q", got.RequestURL, want.RequestURL)
	}
	if got.Metadata["provider"] != want.Metadata["provider"] {
		t.Errorf("plugin saw metadata %v, want %v", got.Metadata, want.Metadata)
	}
}

func TestChain_ApplyResponse_NoneHandled(t *testing.T) {
	c := NewChainWithResponses(nil, []ResponseTransform{
		&fakeResponseTransform{name: "a"},
		&fakeResponseTransform{name: "b"},
	})
	_, _, handled, err := c.ApplyResponse(context.Background(), ResponseInput{Body: []byte(`{}`)})
	if handled || err != nil {
		t.Errorf("ApplyResponse = handled %v err %v, want false/nil", handled, err)
	}
}

func TestChain_ApplyResponse_ErrorShortCircuits(t *testing.T) {
	wantErr := errors.New("response transform failed")
	var log []string
	c := NewChainWithResponses(nil, []ResponseTransform{
		&fakeResponseTransform{name: "a", err: wantErr, transformLog: &log},
		&fakeResponseTransform{name: "b", handled: true, transformLog: &log},
	})
	_, _, handled, err := c.ApplyResponse(context.Background(), ResponseInput{Body: []byte(`{}`)})
	if handled {
		t.Error("handled should be false on error")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("err = %v, want %v", err, wantErr)
	}
	if len(log) != 1 {
		t.Errorf("transform call order = %v, want only [a]", log)
	}
}

// registerFakeResponse registers a factory under typ that yields a handled
// response transform, and cleans it up after the test.
func registerFakeResponse(t *testing.T, typ string) {
	t.Helper()
	if err := plugins.Register(typ, func(name string, _ json.RawMessage, _ plugins.Handle) (plugins.Plugin, error) {
		return &fakeResponseTransform{name: name, handled: true, body: []byte("x")}, nil
	}); err != nil {
		t.Fatalf("Register returned error: %v", err)
	}
	t.Cleanup(func() { plugins.Unregister(typ) })
}

var (
	_ RequestTransform  = (*fakeBothTransform)(nil)
	_ ResponseTransform = (*fakeBothTransform)(nil)
)

type fakeBothTransform struct {
	typedName plugins.TypedName
}

func (f *fakeBothTransform) TypedName() plugins.TypedName {
	return f.typedName
}

func (*fakeBothTransform) Validate([]byte, map[string]string, int64) error {
	return nil
}

func (*fakeBothTransform) Transform([]byte, map[string]string) ([]byte, string, bool, error) {
	return []byte("request"), "application/json", true, nil
}

func (*fakeBothTransform) TransformResponse(context.Context, ResponseInput) ([]byte, string, bool, error) {
	return []byte("response"), "application/json", true, nil
}

func TestBuildChainFromConfig_SameTypeBothDirections(t *testing.T) {
	const typ = "transform_test.both-directions"
	if err := plugins.Register(typ, func(name string, _ json.RawMessage, _ plugins.Handle) (plugins.Plugin, error) {
		return &fakeBothTransform{typedName: plugins.TypedName{Type: typ, Name: name}}, nil
	}); err != nil {
		t.Fatalf("Register returned error: %v", err)
	}
	t.Cleanup(func() { plugins.Unregister(typ) })

	chain, err := BuildChainFromConfig(Config{
		RequestTransforms:  []PluginSpec{{Name: "request", Type: typ}},
		ResponseTransforms: []PluginSpec{{Name: "response", Type: typ}},
	}, plugins.NewHandle(context.Background()))
	if err != nil {
		t.Fatalf("BuildChainFromConfig: %v", err)
	}

	requestBody, _, requestHandled, err := chain.ApplyContext(context.Background(), []byte(`{}`), nil, "https://inference.example/v1/completions")
	if err != nil || !requestHandled || string(requestBody) != "request" {
		t.Errorf("ApplyContext = (%q,%v,%v), want request/handled/nil", requestBody, requestHandled, err)
	}
	responseBody, _, responseHandled, err := chain.ApplyResponse(context.Background(), ResponseInput{Body: []byte(`{}`)})
	if err != nil || !responseHandled || string(responseBody) != "response" {
		t.Errorf("ApplyResponse = (%q,%v,%v), want response/handled/nil", responseBody, responseHandled, err)
	}
}

func TestLoadConfigAndBuildChain_BothDirections(t *testing.T) {
	const reqTyp = "transform_test.both.request"
	const respTyp = "transform_test.both.response"
	registerFake(t, reqTyp)
	registerFakeResponse(t, respTyp)

	path := filepath.Join(t.TempDir(), "transforms.json")
	cfg := `{"requestTransforms":[{"name":"req","type":"transform_test.both.request"}],` +
		`"responseTransforms":[{"name":"resp","type":"transform_test.both.response"}]}`
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	handle := plugins.NewHandle(context.Background())
	chain, err := BuildChainFromConfig(loaded, handle)
	if err != nil {
		t.Fatalf("BuildChainFromConfig: %v", err)
	}
	if chain.Len() != 1 || chain.ResponseLen() != 1 {
		t.Errorf("chain Len = %d ResponseLen = %d, want 1/1", chain.Len(), chain.ResponseLen())
	}
	if handle.Plugin("resp") == nil {
		t.Error("plugin 'resp' not registered on handle")
	}
}

func TestBuildChainFromConfig_DuplicateNameAcrossDirections(t *testing.T) {
	const reqTyp = "transform_test.dup.request"
	const respTyp = "transform_test.dup.response"
	registerFake(t, reqTyp)
	registerFakeResponse(t, respTyp)

	_, err := BuildChainFromConfig(Config{
		RequestTransforms:  []PluginSpec{{Name: "same", Type: reqTyp}},
		ResponseTransforms: []PluginSpec{{Name: "same", Type: respTyp}},
	}, plugins.NewHandle(context.Background()))
	if err == nil {
		t.Fatal("expected error for a plugin name reused across directions")
	}
}

func TestBuildChainFromConfig_NotAResponseTransform(t *testing.T) {
	// registerFake yields a RequestTransform, which is not a ResponseTransform.
	const typ = "transform_test.notresponse"
	registerFake(t, typ)

	_, err := BuildChainFromConfig(Config{
		ResponseTransforms: []PluginSpec{{Name: "n", Type: typ}},
	}, plugins.NewHandle(context.Background()))
	if err == nil {
		t.Fatal("expected error for plugin that does not implement ResponseTransform")
	}
}

func TestBuildChainFromConfig_Empty(t *testing.T) {
	chain, err := BuildChainFromConfig(Config{}, plugins.NewHandle(context.Background()))
	if err != nil {
		t.Fatalf("BuildChainFromConfig(empty): %v", err)
	}
	if chain.Len() != 0 || chain.ResponseLen() != 0 {
		t.Errorf("empty chain Len = %d ResponseLen = %d, want 0/0", chain.Len(), chain.ResponseLen())
	}
}

func TestBuildChainFromConfig_ErrorIncludesListName(t *testing.T) {
	const reqTyp = "transform_test.errname.request"
	const respTyp = "transform_test.errname.response"
	registerFake(t, reqTyp)
	registerFakeResponse(t, respTyp)

	tests := []struct {
		name     string
		cfg      Config
		wantPart string
	}{
		{
			name: "response empty name",
			cfg: Config{
				RequestTransforms:  []PluginSpec{{Name: "r1", Type: reqTyp}},
				ResponseTransforms: []PluginSpec{{Type: respTyp}},
			},
			wantPart: "responseTransforms[0]",
		},
		{
			name: "response missing type",
			cfg: Config{
				ResponseTransforms: []PluginSpec{{Name: "bad"}},
			},
			wantPart: "responseTransforms[0]",
		},
		{
			name: "response duplicate name",
			cfg: Config{
				RequestTransforms:  []PluginSpec{{Name: "dup", Type: reqTyp}},
				ResponseTransforms: []PluginSpec{{Name: "dup", Type: respTyp}},
			},
			wantPart: "responseTransforms[0]",
		},
		{
			name: "response unregistered type",
			cfg: Config{
				ResponseTransforms: []PluginSpec{{Name: "u", Type: "nope.nope"}},
			},
			wantPart: "responseTransforms[0]",
		},
		{
			name: "response wrong interface",
			cfg: Config{
				ResponseTransforms: []PluginSpec{{Name: "wrong", Type: reqTyp}},
			},
			wantPart: "responseTransforms[0]",
		},
		{
			name: "request empty name",
			cfg: Config{
				RequestTransforms: []PluginSpec{{Type: reqTyp}},
			},
			wantPart: "requestTransforms[0]",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := BuildChainFromConfig(tc.cfg, plugins.NewHandle(context.Background()))
			if err == nil {
				t.Fatalf("BuildChainFromConfig(%s) = nil, want error", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantPart) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), tc.wantPart)
			}
		})
	}
}
