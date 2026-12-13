package gcsfilemultipart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform/gcsmultipart"
	"github.com/llm-d/llm-d-async/pkg/plugins"
)

const testProvider = "gcs-file"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func newPlugin(t *testing.T, parameters string, transport http.RoundTripper) *Plugin {
	t.Helper()
	var cfg params
	if err := json.Unmarshal([]byte(parameters), &cfg); err != nil {
		t.Fatalf("decode test parameters: %v", err)
	}
	if len(cfg.Providers) == 0 {
		cfg.Providers = []string{testProvider}
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("encode test parameters: %v", err)
	}
	plugin, err := New("gcs-audio", encoded, plugins.NewHandle(context.Background()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p, ok := plugin.(*Plugin)
	if !ok {
		t.Fatalf("New returned %T, want *Plugin", plugin)
	}
	if transport != nil {
		p.client.Transport = transport
	}
	return p
}

func testProviderMetadata() map[string]string {
	return map[string]string{"provider": testProvider}
}

func transformWithContext(p *Plugin, ctx context.Context, payload []byte, metadata map[string]string, requestURL string) ([]byte, string, bool, error) {
	return p.TransformContext(ctx, payload, metadata, requestURL)
}

func v4SignedURL(expiry time.Time) string {
	return v4SignedURLWithSignature(expiry, "GOOG4-RSA-SHA256", strings.Repeat("ab", 32))
}

func v4SignedURLWithSignature(expiry time.Time, algorithm, signature string) string {
	start := time.Now().UTC().Add(-time.Minute)
	return fmt.Sprintf(
		"https://storage.googleapis.com/bucket/audio.wav?X-Goog-Algorithm=%s&X-Goog-Credential=test%%2F20260618%%2Fauto%%2Fstorage%%2Fgoog4_request&X-Goog-Date=%s&X-Goog-Expires=%d&X-Goog-Signature=%s",
		algorithm, start.Format("20060102T150405Z"), int(expiry.Sub(start).Seconds()), signature,
	)
}

func v4SignedURLWithActiveAt(expiry, activeAt time.Time) string {
	uri := v4SignedURL(expiry)
	parsed, err := url.ParseRequestURI(uri)
	if err != nil {
		panic(err)
	}
	query := parsed.Query()
	query.Set("X-Goog-Date", activeAt.UTC().Format("20060102T150405Z"))
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func v4SignedURLWithExpires(expiry time.Time, expires string) string {
	uri := v4SignedURL(expiry)
	parsed, err := url.ParseRequestURI(uri)
	if err != nil {
		panic(err)
	}
	query := parsed.Query()
	query.Set("X-Goog-Expires", expires)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func parseParts(t *testing.T, contentType string, body []byte) (map[string][]string, map[string][]byte, map[string]string) {
	t.Helper()
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		t.Fatalf("ParseMediaType: %v", err)
	}
	if mediaType != "multipart/form-data" {
		t.Fatalf("media type = %q, want multipart/form-data", mediaType)
	}

	fields := map[string][]string{}
	files := map[string][]byte{}
	filenames := map[string]string{}
	reader := multipart.NewReader(bytes.NewReader(body), params["boundary"])
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("NextPart: %v", err)
		}
		value, err := io.ReadAll(part)
		if err != nil {
			t.Fatalf("read part %q: %v", part.FormName(), err)
		}
		fields[part.FormName()] = append(fields[part.FormName()], string(value))
		if part.FileName() != "" {
			files[part.FormName()] = value
			filenames[part.FormName()] = part.FileName()
		}
	}
	return fields, files, filenames
}

func assertInvalidRequest(t *testing.T, err error) {
	t.Helper()
	var clientErr *asyncapi.ClientError
	if !errors.As(err, &clientErr) {
		t.Fatalf("error = %v, want *asyncapi.ClientError", err)
	}
	if clientErr.ErrorCategory != asyncapi.ErrCategoryInvalidReq {
		t.Fatalf("error category = %s, want %s", clientErr.ErrorCategory, asyncapi.ErrCategoryInvalidReq)
	}
}

func TestTransformContext_BuildsAudioFileMultipart(t *testing.T) {
	audio := []byte("audio bytes")
	for _, endpoint := range []string{
		"https://gateway.example/v1/audio/transcriptions",
		"https://gateway.example/v1/audio/translations",
	} {
		t.Run(endpoint, func(t *testing.T) {
			p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet {
					t.Errorf("method = %s, want GET", req.Method)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(audio)), Header: make(http.Header)}, nil
			}))
			payload := []byte(fmt.Sprintf(`{"model":"whisper","gcs_uri":%q,"language":"en","response_format":"json","timestamp_granularities":["word","segment"]}`, v4SignedURL(time.Now().Add(time.Hour))))

			body, contentType, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), endpoint)
			if err != nil || !handled {
				t.Fatalf("TransformContext = handled %v, err %v; want true, nil", handled, err)
			}
			fields, files, filenames := parseParts(t, contentType, body)
			if !bytes.Equal(files["file"], audio) {
				t.Errorf("file part = %q, want exact audio bytes", files["file"])
			}
			if filenames["file"] != "audio.wav" {
				t.Errorf("filename = %q, want audio.wav", filenames["file"])
			}
			for field, want := range map[string]string{"model": "whisper", "language": "en", "response_format": "json"} {
				if got := fields[field]; len(got) != 1 || got[0] != want {
					t.Errorf("field %s = %v, want [%s]", field, got, want)
				}
			}
			if got, want := fields["timestamp_granularities[]"], []string{"word", "segment"}; !reflect.DeepEqual(got, want) {
				t.Errorf("timestamp_granularities[] = %v, want %v", got, want)
			}
			for _, absent := range []string{"gcs_uri", "url", "file_base64"} {
				if _, ok := fields[absent]; ok {
					t.Errorf("field %s must not be present", absent)
				}
			}
			if strings.Contains(string(body), "X-Goog-Signature") {
				t.Error("multipart body contains the signed URL")
			}
		})
	}
}

func TestTransformContext_RejectsInvalidURLsBeforeDownload(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{"expired", v4SignedURL(time.Now().Add(-time.Minute))},
		{"overflow expiry", v4SignedURLWithExpires(time.Now().Add(time.Hour), "9223372037")},
		{"percent-encoded expires", v4SignedURLWithExpires(time.Now().Add(time.Hour), "%ZZ")},
		{"invalid signature format", strings.Replace(v4SignedURL(time.Now().Add(time.Hour)), strings.Repeat("ab", 32), "not-hex!", 1)},
		{"unsupported host", strings.Replace(v4SignedURL(time.Now().Add(time.Hour)), "storage.googleapis.com", "evil.example", 1)},
		{"http scheme", strings.Replace(v4SignedURL(time.Now().Add(time.Hour)), "https://", "http://", 1)},
		{"unsigned", "https://storage.googleapis.com/bucket/audio.wav"},
		{"gs uri", "gs://bucket/audio.wav"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
				t.Fatal("invalid URL must not be downloaded")
				return nil, nil
			}))
			payload, _ := json.Marshal(map[string]string{"model": "whisper", "gcs_uri": tc.url})

			_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
			if handled {
				t.Error("handled = true, want false")
			}
			assertInvalidRequest(t, err)
			if strings.Contains(err.Error(), "X-Goog-Signature") {
				t.Error("error exposes the signed URL")
			}
		})
	}
}

func TestTransformContext_GSURIReportsHTTPSError(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	payload := []byte(`{"gcs_uri":"gs://bucket/audio.wav"}`)

	_, _, _, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	assertInvalidRequest(t, err)
	if !strings.Contains(err.Error(), "must use HTTPS") {
		t.Errorf("error = %v, want it to say the URL must use HTTPS", err)
	}
}

func TestTransformContext_RejectsConflictingMediaFields(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("conflicting media fields must be rejected before download")
		return nil, nil
	}))
	signedURL := v4SignedURL(time.Now().Add(time.Hour))
	tests := []struct {
		name    string
		payload string
	}{
		{"file", fmt.Sprintf(`{"gcs_uri":%q,"file":"other.wav"}`, signedURL)},
		{"file_base64", fmt.Sprintf(`{"gcs_uri":%q,"file_base64":"QUJD"}`, signedURL)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, handled, err := transformWithContext(p, context.Background(), []byte(tc.payload), testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
			if handled {
				t.Error("handled = true, want false on rejection")
			}
			assertInvalidRequest(t, err)
		})
	}
}

func TestTransformContext_RejectsNonStringMediaFields(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid media fields must be rejected before download")
		return nil, nil
	}))
	signedURL := v4SignedURL(time.Now().Add(time.Hour))
	tests := []struct {
		name    string
		payload string
	}{
		{"gcs_uri number", `{"gcs_uri":123}`},
		{"gcs_uri null", `{"gcs_uri":null}`},
		{"file_base64 number", fmt.Sprintf(`{"gcs_uri":%q,"file_base64":123}`, signedURL)},
		{"file_base64 null", fmt.Sprintf(`{"gcs_uri":%q,"file_base64":null}`, signedURL)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, handled, err := transformWithContext(p, context.Background(), []byte(tc.payload), testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
			if handled {
				t.Error("handled = true, want false on rejection")
			}
			assertInvalidRequest(t, err)
		})
	}
}

// The file plugin runs first, so this test fails if it claims a request whose
// provider is not in its providers list.
func TestChainApplyContext_SelectsGCSPluginByProvider(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("gcs_file_multipart must not download a request for another provider")
		return nil, nil
	}))
	urlPlugin, err := gcsmultipart.New("gcs-url", json.RawMessage(`{"providers":["whisper-url"]}`), plugins.NewHandle(context.Background()))
	if err != nil {
		t.Fatalf("create gcs_uri_multipart: %v", err)
	}
	chain := transform.NewChain([]transform.RequestTransform{p, urlPlugin.(transform.RequestTransform)})
	metadata := map[string]string{"provider": "whisper-url"}
	deadline := time.Now().Add(30 * time.Minute)
	signedURL := fmt.Sprintf("https://storage.googleapis.com/bucket/audio.wav?Expires=%d", time.Now().Add(time.Hour).Unix())
	payload := []byte(fmt.Sprintf(`{"model":"whisper","gcs_uri":%q}`, signedURL))
	endpoint := "https://gateway.example/v1/audio/transcriptions"

	if err := chain.Validate(payload, metadata, deadline.Unix()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	body, contentType, handled, err := chain.ApplyContext(context.Background(), payload, metadata, endpoint)
	if err != nil || !handled {
		t.Fatalf("ApplyContext: handled=%v err=%v, want handled=true", handled, err)
	}
	fields, _, _ := parseParts(t, contentType, body)
	if got := fields["url"]; len(got) != 1 || got[0] != signedURL {
		t.Errorf("url field = %v, want signed URL", got)
	}
	if _, ok := fields["file"]; ok {
		t.Error("gcs_file_multipart must not claim the whisper-url provider")
	}
}

func TestSignedURL_QueryKeyCasing(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	deadline := time.Now().Add(time.Hour)
	signed := v4SignedURL(deadline.Add(time.Hour))
	lowercaseKeys := strings.NewReplacer(
		"X-Goog-Algorithm", "x-goog-algorithm",
		"X-Goog-Credential", "x-goog-credential",
		"X-Goog-Date", "x-goog-date",
		"X-Goog-Expires", "x-goog-expires",
		"X-Goog-Signature", "x-goog-signature",
	)

	tests := []struct {
		name      string
		url       string
		wantError bool
	}{
		{name: "lowercase keys", url: lowercaseKeys.Replace(signed)},
		{name: "uppercase key", url: strings.Replace(signed, "X-Goog-Signature", "X-GOOG-SIGNATURE", 1)},
		{name: "mixed casing", url: strings.Replace(signed, "X-Goog-Signature", "x-goog-signature", 1)},
		{name: "duplicate key with different casing", url: signed + "&x-goog-expires=", wantError: true},
		{name: "repeated exact key", url: signed + "&X-Goog-Expires=", wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := p.parseSignedURL(tc.url, deadline)
			if tc.wantError {
				assertInvalidRequest(t, err)
				return
			}
			if err != nil {
				t.Fatalf("parseSignedURL: %v", err)
			}
			if parsed.String() != tc.url {
				t.Error("parseSignedURL changed the signed URL")
			}
		})
	}
}

func TestSignedURL_ObjectPath(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com","my-bucket.storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	deadline := time.Now().Add(time.Hour)
	signed := v4SignedURL(time.Now().Add(2 * time.Hour))
	withTarget := func(target string) string {
		return strings.Replace(signed, "storage.googleapis.com/bucket/audio.wav", target, 1)
	}
	tests := []struct {
		name      string
		url       string
		wantError bool
	}{
		{"path-style bucket and object", signed, false},
		{"path-style without object", withTarget("storage.googleapis.com/audio.wav"), true},
		{"virtual-hosted root object", withTarget("my-bucket.storage.googleapis.com/audio.wav"), false},
		{"virtual-hosted nested object", withTarget("my-bucket.storage.googleapis.com/folder/audio.wav"), false},
		{"virtual-hosted without object", withTarget("my-bucket.storage.googleapis.com/"), true},
		{"path-style without bucket name", withTarget("storage.googleapis.com//audio.wav"), true},
		{"path-style bucket without object", withTarget("storage.googleapis.com/bucket/"), true},
		{"path-style object name starts with slash", withTarget("storage.googleapis.com/bucket/%2Faudio.wav"), false},
		{"path-style object named slash", withTarget("storage.googleapis.com/bucket/%2F"), false},
		{"virtual-hosted object name starts with slash", withTarget("my-bucket.storage.googleapis.com/%2Faudio.wav"), false},
		{"virtual-hosted object named slash", withTarget("my-bucket.storage.googleapis.com/%2F"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := p.parseSignedURL(tc.url, deadline)
			if tc.wantError {
				assertInvalidRequest(t, err)
				return
			}
			if err != nil {
				t.Errorf("parseSignedURL: %v", err)
			}
		})
	}
}

func TestValidate_UsesOriginalRequestDeadline(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("URL expiring before the request deadline must be rejected before download")
		return nil, nil
	}))
	requestDeadline := time.Now().Add(2 * time.Hour).Unix()
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	err := p.Validate(payload, testProviderMetadata(), requestDeadline)
	assertInvalidRequest(t, err)
}

func TestSignedURL_ActiveTimeWindow(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	deadline := time.Now().Add(time.Hour)
	expiry := time.Now().Add(2 * time.Hour)

	tests := []struct {
		name      string
		activeAt  time.Time
		wantError bool
	}{
		{name: "active within the fifteen minute window", activeAt: time.Now().Add(14 * time.Minute)},
		{name: "active after the fifteen minute window", activeAt: time.Now().Add(16 * time.Minute), wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := p.parseSignedURL(v4SignedURLWithActiveAt(expiry, tc.activeAt), deadline)
			if tc.wantError {
				assertInvalidRequest(t, err)
				return
			}
			if err != nil {
				t.Fatalf("parseSignedURL: %v", err)
			}
		})
	}
}

func TestTransformContext_DownloadsVirtualHostedURL(t *testing.T) {
	signedURL := strings.Replace(v4SignedURL(time.Now().Add(time.Hour)), "storage.googleapis.com/bucket/audio.wav", "my-bucket.storage.googleapis.com/audio.wav", 1)
	p := newPlugin(t, `{"allowedHosts":["my-bucket.storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "my-bucket.storage.googleapis.com" || req.URL.Path != "/audio.wav" {
			t.Errorf("download URL = %s%s, want my-bucket.storage.googleapis.com/audio.wav", req.URL.Host, req.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("audio")), Header: make(http.Header)}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"model":"whisper","gcs_uri":%q}`, signedURL))

	body, contentType, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if err != nil || !handled {
		t.Fatalf("TransformContext = handled %v, err %v; want true, nil", handled, err)
	}
	_, files, filenames := parseParts(t, contentType, body)
	if string(files["file"]) != "audio" || filenames["file"] != "audio.wav" {
		t.Errorf("file part = %q named %q, want %q named %q", files["file"], filenames["file"], "audio", "audio.wav")
	}
}

func TestSignedURL_AcceptsV4SignatureAlgorithms(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	deadline := time.Now().Add(time.Hour)
	tests := []struct {
		name string
		url  string
	}{
		{
			name: "RSA 2048-bit signature",
			url:  v4SignedURLWithSignature(time.Now().Add(2*time.Hour), "GOOG4-RSA-SHA256", strings.Repeat("ab", 256)),
		},
		{
			name: "HMAC-SHA256 signature",
			url:  v4SignedURLWithSignature(time.Now().Add(2*time.Hour), "GOOG4-HMAC-SHA256", strings.Repeat("cd", 32)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := p.parseSignedURL(tc.url, deadline); err != nil {
				t.Fatalf("parseSignedURL: %v", err)
			}
		})
	}
}

func TestSignedURL_RejectsInvalidHMACSignatureLength(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, nil)
	signedURL := v4SignedURLWithSignature(
		time.Now().Add(2*time.Hour), "GOOG4-HMAC-SHA256", strings.Repeat("ab", 256))
	_, err := p.parseSignedURL(signedURL, time.Now().Add(time.Hour))
	assertInvalidRequest(t, err)
}

func TestTransformContext_NotHandledForUnrelatedEndpoint(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("unrelated endpoint must not be downloaded")
		return nil, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	body, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/chat/completions")
	if err != nil || handled || body != nil {
		t.Fatalf("TransformContext = (%q,%v,%v), want nil/false/nil", body, handled, err)
	}
}

func TestSupportedAudioEndpoint(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{name: "base path prefix", url: "https://gateway.example/prefix/v1/audio/transcriptions"},
		{name: "trailing slash", url: "https://gateway.example/v1/audio/translations/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !supportedAudioEndpoint(tt.url) {
				t.Errorf("supportedAudioEndpoint(%q) = false, want true", tt.url)
			}
		})
	}
}

func TestTransformContext_RejectsRedirectToUnapprovedHost(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("Location", "https://evil.example/audio.wav")
		return &http.Response{StatusCode: http.StatusFound, Header: header, Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if handled {
		t.Error("handled = true, want false")
	}
	assertInvalidRequest(t, err)
}

func TestTransformContext_RejectsOversizedDownload(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":3}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader([]byte("abcd")))}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if handled {
		t.Error("handled = true, want false")
	}
	assertInvalidRequest(t, err)
}

func TestTransformContext_HTTPStatuses(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		category   asyncapi.ErrorCategory
		retryAfter time.Duration
	}{
		{"missing object", http.StatusNotFound, asyncapi.ErrCategoryInvalidReq, 0},
		{"rate limited", http.StatusTooManyRequests, asyncapi.ErrCategoryRateLimit, 30 * time.Second},
		{"server error", http.StatusInternalServerError, asyncapi.ErrCategoryServer, 7 * time.Second},
		{"request timeout", http.StatusRequestTimeout, asyncapi.ErrCategoryServer, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
				header := make(http.Header)
				if tc.retryAfter > 0 {
					header.Set("Retry-After", strconv.FormatInt(int64(tc.retryAfter/time.Second), 10))
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader("response")), Header: header}, nil
			}))
			payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

			_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
			if handled {
				t.Error("handled = true, want false")
			}
			var clientErr *asyncapi.ClientError
			if !errors.As(err, &clientErr) || clientErr.ErrorCategory != tc.category {
				t.Fatalf("error = %v, want category %s", err, tc.category)
			}
			if clientErr.RetryAfter != tc.retryAfter {
				t.Errorf("RetryAfter = %v, want %v", clientErr.RetryAfter, tc.retryAfter)
			}
		})
	}
}

func TestTransformContext_ConnectionFailureIsRetryable(t *testing.T) {
	signedURL := v4SignedURL(time.Now().Add(time.Hour))
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, &url.Error{Op: "Get", URL: signedURL, Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, signedURL))

	_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if handled {
		t.Error("handled = true, want false")
	}
	var clientErr *asyncapi.ClientError
	if !errors.As(err, &clientErr) || clientErr.ErrorCategory != asyncapi.ErrCategoryServer {
		t.Fatalf("error = %v, want SERVER_ERROR", err)
	}
	if strings.Contains(err.Error(), signedURL) || strings.Contains(err.Error(), "X-Goog-Signature") {
		t.Error("connection failure exposes the signed URL")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("error = %v, want the network cause to be kept", err)
	}
}

// A redirect with a malformed Location makes the HTTP client copy that header
// into plain error text. The error must not carry any part of it.
func TestTransformContext_MalformedRedirectDoesNotExposeSignature(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("Location", "https://storage.googleapis.com/bucket/other.wav?X-Goog-Signature=deadbeef#%zz")
		return &http.Response{StatusCode: http.StatusFound, Header: header, Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if handled {
		t.Error("handled = true, want false")
	}
	var clientErr *asyncapi.ClientError
	if !errors.As(err, &clientErr) || clientErr.ErrorCategory != asyncapi.ErrCategoryServer {
		t.Fatalf("error = %v, want SERVER_ERROR", err)
	}
	for _, leaked := range []string{"X-Goog-Signature", "deadbeef", "other.wav", "Location"} {
		if strings.Contains(err.Error(), leaked) {
			t.Errorf("error %q exposes %q", err.Error(), leaked)
		}
	}
}

func TestTransformContext_ContextCancellationAndTimeout(t *testing.T) {
	tests := []struct {
		name string
		ctx  func(t *testing.T) context.Context
		want error
	}{
		{
			name: "cancellation",
			ctx: func(t *testing.T) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			want: context.Canceled,
		},
		{
			name: "timeout",
			ctx: func(t *testing.T) context.Context {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				t.Cleanup(cancel)
				return ctx
			},
			want: context.DeadlineExceeded,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}))
			payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

			_, _, handled, err := transformWithContext(p, tc.ctx(t), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
			if handled {
				t.Error("handled = true, want false")
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestTransformContext_SanitizesFilename(t *testing.T) {
	signedURL := strings.Replace(v4SignedURL(time.Now().Add(time.Hour)), "/bucket/audio.wav", "/bucket/audio%20name%22.wav", 1)
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("audio"))}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, signedURL))

	body, contentType, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if err != nil || !handled {
		t.Fatalf("TransformContext = handled %v, err %v", handled, err)
	}
	_, _, filenames := parseParts(t, contentType, body)
	if filenames["file"] != "audio_name_.wav" {
		t.Errorf("filename = %q, want audio_name_.wav", filenames["file"])
	}
}

func TestNew_Parameters(t *testing.T) {
	tests := []struct {
		name      string
		params    string
		wantError bool
	}{
		{"array and integer", `{"providers":["gcs-file"],"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, false},
		{"encoded array and string", `{"providers":["gcs-file"],"allowedHosts":"[\"storage.googleapis.com\"]","maxFileBytes":"1024"}`, false},
		{"missing providers", `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, true},
		{"empty providers", `{"providers":[],"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, true},
		{"empty provider", `{"providers":[""],"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, true},
		{"missing allowed hosts", `{"providers":["gcs-file"],"maxFileBytes":1024}`, true},
		{"empty allowed hosts", `{"providers":["gcs-file"],"allowedHosts":"[]","maxFileBytes":1024}`, true},
		{"missing max bytes", `{"providers":["gcs-file"],"allowedHosts":["storage.googleapis.com"]}`, true},
		{"zero max bytes", `{"providers":["gcs-file"],"allowedHosts":["storage.googleapis.com"],"maxFileBytes":0}`, true},
		{"invalid host", `{"providers":["gcs-file"],"allowedHosts":["https://storage.googleapis.com"],"maxFileBytes":1024}`, true},
		{"invalid host trailing colon", `{"providers":["gcs-file"],"allowedHosts":["storage.googleapis.com:"],"maxFileBytes":1024}`, true},
		{"unknown field", `{"providers":["gcs-file"],"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024,"foo":1}`, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New("test", json.RawMessage(tc.params), plugins.NewHandle(context.Background()))
			if tc.wantError && err == nil {
				t.Error("New = nil error, want error")
			}
			if !tc.wantError && err != nil {
				t.Errorf("New = %v, want nil", err)
			}
		})
	}
}

func TestTransformContext_CancelledContextDoesNotClaimWithoutGCSURI(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("request without gcs_uri must not trigger download")
		return nil, nil
	}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	body, contentType, handled, err := transformWithContext(p, ctx, []byte(`{"model":"whisper"}`), testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if err != nil || handled || body != nil || contentType != "" {
		t.Fatalf("TransformContext = (%q, %q, %v, %v), want nil/empty/false/nil", body, contentType, handled, err)
	}
}

func TestTransformContext_RejectsTooManyRedirects(t *testing.T) {
	p := newPlugin(t, `{"allowedHosts":["storage.googleapis.com"],"maxFileBytes":1024}`, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("Location", "https://storage.googleapis.com/bucket/next.wav?X-Goog-Signature=secret")
		return &http.Response{StatusCode: http.StatusFound, Header: header, Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	payload := []byte(fmt.Sprintf(`{"gcs_uri":%q}`, v4SignedURL(time.Now().Add(time.Hour))))

	_, _, handled, err := transformWithContext(p, context.Background(), payload, testProviderMetadata(), "https://gateway.example/v1/audio/transcriptions")
	if handled {
		t.Error("handled = true, want false")
	}
	assertInvalidRequest(t, err)
	if strings.Contains(err.Error(), "X-Goog-Signature") || strings.Contains(err.Error(), "secret") {
		t.Errorf("error %q exposes redirect URL or signature", err.Error())
	}
}
