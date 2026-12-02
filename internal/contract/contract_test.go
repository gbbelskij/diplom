package contract_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
)

func violations(t *testing.T, err error) []string {
	t.Helper()
	if err == nil {
		return nil
	}
	var verr *protovalidate.ValidationError
	require.ErrorAs(t, err, &verr)
	out := make([]string, 0, len(verr.Violations))
	for _, v := range verr.Violations {
		path := protovalidate.FieldPathString(v.Proto.GetField())
		if path == "" {
			path = v.Proto.GetRuleId()
		}
		out = append(out, path)
	}
	return out
}

func validPut() *configplatformv1.PutConfigRequest {
	return &configplatformv1.PutConfigRequest{
		Namespace:       "payments.prod",
		Key:             "rate-limits",
		Content:         `{"rps":100}`,
		ExpectedVersion: 3,
	}
}

func withPut(mutate func(*configplatformv1.PutConfigRequest)) *configplatformv1.PutConfigRequest {
	r := validPut()
	mutate(r)
	return r
}

func subscribe(s *configplatformv1.Subscribe) *configplatformv1.WatchRequest {
	return &configplatformv1.WatchRequest{Kind: &configplatformv1.WatchRequest_Subscribe{Subscribe: s}}
}

func TestRequestValidation(t *testing.T) {
	validator, err := protovalidate.New()
	require.NoError(t, err)

	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		msg  proto.Message
		want []string
	}{
		{"valid put", validPut(), nil},
		{"feature flag put", withPut(func(r *configplatformv1.PutConfigRequest) {
			r.Key = "new-checkout"
			r.Kind = configplatformv1.ConfigKind_CONFIG_KIND_FEATURE_FLAG
			r.ExpectedVersion = 0
		}), nil},
		{"namespace without environment", withPut(func(r *configplatformv1.PutConfigRequest) { r.Namespace = "payments" }), []string{"namespace"}},
		{"uppercase namespace", withPut(func(r *configplatformv1.PutConfigRequest) { r.Namespace = "Payments.prod" }), []string{"namespace"}},
		{"three-level namespace", withPut(func(r *configplatformv1.PutConfigRequest) { r.Namespace = "payments.prod.eu" }), []string{"namespace"}},
		{"key with colon breaks custom verbs", withPut(func(r *configplatformv1.PutConfigRequest) { r.Key = "rate:limits" }), []string{"key"}},
		{"key with slash breaks routing", withPut(func(r *configplatformv1.PutConfigRequest) { r.Key = "rate/limits" }), []string{"key"}},
		{"empty content", withPut(func(r *configplatformv1.PutConfigRequest) { r.Content = "" }), []string{"content"}},
		{"content above 1 MiB", withPut(func(r *configplatformv1.PutConfigRequest) { r.Content = strings.Repeat("a", 1<<20+1) }), []string{"content"}},
		{"negative expected version", withPut(func(r *configplatformv1.PutConfigRequest) { r.ExpectedVersion = -1 }), []string{"expected_version"}},
		{"undefined kind", withPut(func(r *configplatformv1.PutConfigRequest) { r.Kind = 42 }), []string{"kind"}},
		{"schema ref with bad name", withPut(func(r *configplatformv1.PutConfigRequest) {
			r.Schema = &configplatformv1.SchemaRef{Name: "Bad Name"}
		}), []string{"schema.name"}},
		{"rollback to version zero", &configplatformv1.RollbackRequest{Namespace: "payments.prod", Key: "rate-limits", ToVersion: 0, ExpectedVersion: 45}, []string{"to_version"}},
		{"delete requires expected version", &configplatformv1.DeleteConfigRequest{Namespace: "payments.prod", Key: "rate-limits"}, []string{"expected_version"}},
		{"diff of the same version", &configplatformv1.DiffVersionsRequest{Namespace: "payments.prod", Key: "rate-limits", FromVersion: 2, ToVersion: 2}, []string{"diff_versions.distinct"}},
		{"page size above limit", &configplatformv1.ListVersionsRequest{Namespace: "payments.prod", Key: "rate-limits", PageSize: 501}, []string{"page_size"}},
		{"audit without filters", &configplatformv1.ListAuditRequest{}, nil},
		{"audit with bad namespace", &configplatformv1.ListAuditRequest{Namespace: "payments"}, []string{"namespace"}},
		{"audit with inverted range", &configplatformv1.ListAuditRequest{
			StartTime: timestamppb.New(now),
			EndTime:   timestamppb.New(now.Add(-time.Hour)),
		}, []string{"list_audit.time_range"}},
		{"empty watch request", &configplatformv1.WatchRequest{}, []string{"kind"}},
		{"subscribe with known versions", subscribe(&configplatformv1.Subscribe{
			Namespace:     "payments.prod",
			KnownVersions: map[string]int64{"rate-limits": 41, "new-checkout": 0},
		}), nil},
		{"subscribe with negative known version", subscribe(&configplatformv1.Subscribe{
			Namespace:     "payments.prod",
			KnownVersions: map[string]int64{"rate-limits": -1},
		}), []string{`subscribe.known_versions["rate-limits"]`}},
		{"subscribe with duplicate keys", subscribe(&configplatformv1.Subscribe{
			Namespace: "payments.prod",
			Keys:      []string{"rate-limits", "rate-limits"},
		}), []string{"subscribe.keys"}},
		{"ack of version zero", &configplatformv1.WatchRequest{Kind: &configplatformv1.WatchRequest_Ack{
			Ack: &configplatformv1.Ack{Namespace: "payments.prod", Key: "rate-limits"},
		}}, []string{"ack.version"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, violations(t, validator.Validate(tc.msg)))
		})
	}
}

type recordingServer struct {
	configplatformv1.UnimplementedConfigServiceServer
	mu   sync.Mutex
	last proto.Message
}

func (s *recordingServer) record(m proto.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last = m
}

func (s *recordingServer) take() proto.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.last
	s.last = nil
	return m
}

func (s *recordingServer) PutConfig(_ context.Context, r *configplatformv1.PutConfigRequest) (*configplatformv1.PutConfigResponse, error) {
	s.record(r)
	return &configplatformv1.PutConfigResponse{Config: &configplatformv1.ConfigVersion{
		Namespace:  r.GetNamespace(),
		Key:        r.GetKey(),
		Version:    r.GetExpectedVersion() + 1,
		ChangeType: configplatformv1.ChangeType_CHANGE_TYPE_UPDATED,
		Content:    r.GetContent(),
	}}, nil
}

func (s *recordingServer) Rollback(_ context.Context, r *configplatformv1.RollbackRequest) (*configplatformv1.RollbackResponse, error) {
	s.record(r)
	return &configplatformv1.RollbackResponse{}, nil
}

func (s *recordingServer) DeleteConfig(_ context.Context, r *configplatformv1.DeleteConfigRequest) (*configplatformv1.DeleteConfigResponse, error) {
	s.record(r)
	return &configplatformv1.DeleteConfigResponse{}, nil
}

func (s *recordingServer) DiffVersions(_ context.Context, r *configplatformv1.DiffVersionsRequest) (*configplatformv1.DiffVersionsResponse, error) {
	s.record(r)
	return &configplatformv1.DiffVersionsResponse{}, nil
}

func (s *recordingServer) ValidateConfig(_ context.Context, r *configplatformv1.ValidateConfigRequest) (*configplatformv1.ValidateConfigResponse, error) {
	s.record(r)
	return &configplatformv1.ValidateConfigResponse{Valid: true}, nil
}

func (s *recordingServer) GetSchema(_ context.Context, r *configplatformv1.GetSchemaRequest) (*configplatformv1.GetSchemaResponse, error) {
	s.record(r)
	return &configplatformv1.GetSchemaResponse{}, nil
}

func (s *recordingServer) ListAudit(_ context.Context, r *configplatformv1.ListAuditRequest) (*configplatformv1.ListAuditResponse, error) {
	s.record(r)
	return &configplatformv1.ListAuditResponse{}, nil
}

func TestRESTMapping(t *testing.T) {
	srv := &recordingServer{}
	mux := runtime.NewServeMux()
	require.NoError(t, configplatformv1.RegisterConfigServiceHandlerServer(t.Context(), mux, srv))

	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		want       proto.Message
		wantBody   string
	}{
		{
			name:       "put config",
			method:     http.MethodPut,
			target:     "/v1/namespaces/payments.prod/configs/rate-limits",
			body:       `{"content":"{\"rps\":100}","expectedVersion":"3","comment":"raise limit"}`,
			wantStatus: http.StatusOK,
			want: &configplatformv1.PutConfigRequest{
				Namespace:       "payments.prod",
				Key:             "rate-limits",
				Content:         `{"rps":100}`,
				ExpectedVersion: 3,
				Comment:         "raise limit",
			},
			wantBody: `"content":"{\"rps\":100}"`,
		},
		{
			name:       "rollback custom verb",
			method:     http.MethodPost,
			target:     "/v1/namespaces/payments.prod/configs/rate-limits:rollback",
			body:       `{"toVersion":"41","expectedVersion":"45","comment":"revert"}`,
			wantStatus: http.StatusOK,
			want: &configplatformv1.RollbackRequest{
				Namespace:       "payments.prod",
				Key:             "rate-limits",
				ToVersion:       41,
				ExpectedVersion: 45,
				Comment:         "revert",
			},
		},
		{
			name:       "validate custom verb",
			method:     http.MethodPost,
			target:     "/v1/namespaces/payments.prod/configs/new-checkout:validate",
			body:       `{"content":"{\"enabled\":true}","kind":"CONFIG_KIND_FEATURE_FLAG"}`,
			wantStatus: http.StatusOK,
			want: &configplatformv1.ValidateConfigRequest{
				Namespace: "payments.prod",
				Key:       "new-checkout",
				Content:   `{"enabled":true}`,
				Kind:      configplatformv1.ConfigKind_CONFIG_KIND_FEATURE_FLAG,
			},
		},
		{
			name:       "delete with query parameters",
			method:     http.MethodDelete,
			target:     "/v1/namespaces/payments.prod/configs/rate-limits?expectedVersion=5&comment=cleanup",
			wantStatus: http.StatusOK,
			want: &configplatformv1.DeleteConfigRequest{
				Namespace:       "payments.prod",
				Key:             "rate-limits",
				ExpectedVersion: 5,
				Comment:         "cleanup",
			},
		},
		{
			name:       "diff",
			method:     http.MethodGet,
			target:     "/v1/namespaces/payments.prod/configs/rate-limits/diff?fromVersion=40&toVersion=41",
			wantStatus: http.StatusOK,
			want: &configplatformv1.DiffVersionsRequest{
				Namespace:   "payments.prod",
				Key:         "rate-limits",
				FromVersion: 40,
				ToVersion:   41,
			},
		},
		{
			name:       "schema version",
			method:     http.MethodGet,
			target:     "/v1/namespaces/payments.prod/schemas/rate-limits?version=2",
			wantStatus: http.StatusOK,
			want: &configplatformv1.GetSchemaRequest{
				Namespace: "payments.prod",
				Name:      "rate-limits",
				Version:   2,
			},
		},
		{
			name:       "audit filters",
			method:     http.MethodGet,
			target:     "/v1/audit?namespace=payments.prod&action=AUDIT_ACTION_CONFIG_ROLLBACK&startTime=2026-11-01T00:00:00Z&pageSize=50",
			wantStatus: http.StatusOK,
			want: &configplatformv1.ListAuditRequest{
				Namespace: "payments.prod",
				Action:    configplatformv1.AuditAction_AUDIT_ACTION_CONFIG_ROLLBACK,
				StartTime: timestamppb.New(start),
				PageSize:  50,
			},
		},
		{
			name:       "unimplemented rpc maps to 501",
			method:     http.MethodGet,
			target:     "/v1/namespaces/payments.prod",
			wantStatus: http.StatusNotImplemented,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			got := srv.take()
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			assert.True(t, proto.Equal(tc.want, got), "want %v\n got %v", tc.want, got)
			if tc.wantBody != "" {
				assert.Contains(t, rec.Body.String(), tc.wantBody)
			}
		})
	}
}

func TestEventCarriesFullState(t *testing.T) {
	event := &configplatformv1.ConfigEvent{
		EventId:     "0193b0a8-6a2e-7c7e-9a49-2b9c1f1f0a01",
		ChangeType:  configplatformv1.ChangeType_CHANGE_TYPE_ROLLED_BACK,
		Namespace:   "payments.prod",
		Key:         "rate-limits",
		Kind:        configplatformv1.ConfigKind_CONFIG_KIND_JSON,
		Version:     46,
		Revision:    1042,
		Content:     []byte(`{"rps":100}`),
		ContentHash: "8d4f",
		Author:      "alice",
		CreatedAt:   timestamppb.New(time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)),
	}
	wire, err := proto.Marshal(event)
	require.NoError(t, err)

	var decoded configplatformv1.ConfigEvent
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	assert.True(t, proto.Equal(event, &decoded))
	assert.Less(t, len(wire), 128, "an event with a small config stays compact on the wire")
}
