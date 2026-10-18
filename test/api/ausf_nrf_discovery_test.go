// Copy into AUSF v1.4.3 internal/sbi/consumer for its NRF HTTP API regression.
package consumer

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	ausfContext "github.com/free5gc/ausf/internal/context"
	"github.com/free5gc/openapi/models"
	Nnrf "github.com/free5gc/openapi/nrf/NFDiscovery"
)

type discoveryAPITransport struct {
	failures, calls int
	base            http.RoundTripper
}

func (r *discoveryAPITransport) RoundTrip(request *http.Request) (*http.Response, error) {
	r.calls++
	if r.calls <= r.failures {
		return nil, errors.New("http2: client conn could not be established")
	}
	return r.base.RoundTrip(request)
}

func TestAUSFDiscoveryAPIContract(t *testing.T) {
	for _, tc := range []struct {
		name               string
		failures, status   int
		calls, serverCalls int
		wantError          bool
	}{
		{"transient_setup_then_success", 1, 200, 2, 1, false},
		{"exhausted_setup_failures", 5, 200, 3, 0, true},
		{"semantic_unavailable_no_retry", 0, 503, 1, 1, true},
		{"semantic_unauthorized_no_retry", 0, 401, 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				serverCalls++
				if r.Method != http.MethodGet || r.URL.Path != "/nnrf-disc/v1/nf-instances" ||
					r.URL.Query().Get("target-nf-type") != "UDM" || r.URL.Query().Get("requester-nf-type") != "AUSF" {
					t.Errorf("Unexpected NRF API request: %s %s", r.Method, r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				if tc.status == 200 {
					_, _ = w.Write([]byte(`{"validityPeriod":60,"nfInstances":[]}`))
				} else {
					_, _ = w.Write([]byte(`{"status":503,"cause":"TEST_RESPONSE"}`))
				}
			}))
			defer server.Close()
			transport := &discoveryAPITransport{failures: tc.failures, base: server.Client().Transport}
			config := Nnrf.NewConfiguration()
			config.SetBasePath(server.URL)
			config.SetHTTPClient(&http.Client{Transport: transport})
			service := &nnrfService{nfDiscClients: map[string]*Nnrf.APIClient{server.URL: Nnrf.NewAPIClient(config)}}
			ctx := ausfContext.GetSelf()
			before := ctx.OAuth2Required
			ctx.OAuth2Required = false
			defer func() { ctx.OAuth2Required = before }()
			requester, target := models.NrfNfManagementNfType_AUSF, models.NrfNfManagementNfType_UDM
			result, err := service.SendSearchNFInstances(server.URL, target, requester,
				Nnrf.SearchNFInstancesRequest{RequesterNfType: &requester, TargetNfType: &target,
					ServiceNames: []models.ServiceName{models.ServiceName_NUDM_UEAU}})
			if (err != nil) != tc.wantError || (!tc.wantError && result == nil) ||
				transport.calls != tc.calls || serverCalls != tc.serverCalls {
				t.Fatalf("error=%v calls=%d serverCalls=%d; want error=%v calls=%d serverCalls=%d",
					err, transport.calls, serverCalls, tc.wantError, tc.calls, tc.serverCalls)
			}
		})
	}
}
