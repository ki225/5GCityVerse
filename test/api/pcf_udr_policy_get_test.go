// Copy into the pinned PCF consumer package for its UDR HTTP API regression.
package consumer

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/openapi/udr/DataRepository"
	pcfContext "github.com/free5gc/pcf/internal/context"
	"github.com/free5gc/pcf/pkg/factory"
)

type policyAPIApp struct{ state *pcfContext.PCFContext }

func (a policyAPIApp) Config() *factory.Config          { return nil }
func (a policyAPIApp) Context() *pcfContext.PCFContext  { return a.state }
func (a policyAPIApp) CancelContext() context.Context  { return context.Background() }

type policyAPITransport struct {
	failures int32
	calls atomic.Int32
	base http.RoundTripper
}

func (r *policyAPITransport) RoundTrip(request *http.Request) (*http.Response,error) {
	if r.calls.Add(1)<=r.failures { return nil,errors.New("http2: client conn could not be established") }
	return r.base.RoundTrip(request)
}

func TestPCFUDRPolicyReadAPIContract(t *testing.T) {
	for _, endpoint:=range []string{"am-data","sm-data"} {
		for _,tc:=range []struct {
			name string
			failures,status,calls,serverCalls int
			wantError bool
		}{
			{"transient_setup_then_success",1,200,2,1,false},
			{"exhausted_setup_failures",5,200,3,0,true},
			{"semantic_unavailable_no_retry",0,503,1,1,true},
			{"semantic_unauthorized_no_retry",0,401,1,1,true},
		} {
			t.Run(endpoint+"/"+tc.name,func(t *testing.T) {
				var serverCalls atomic.Int32
				server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
					serverCalls.Add(1)
					if r.Method!=http.MethodGet || r.URL.Path!="/nudr-dr/v2/policy-data/ues/imsi-208930100000021/"+endpoint {
						t.Errorf("Unexpected UDR policy request: %s %s",r.Method,r.URL)
					}
					w.Header().Set("Content-Type","application/json")
					w.WriteHeader(tc.status)
					if tc.status==200 { _,_=w.Write([]byte(`{}`)) } else { _,_=w.Write([]byte(`{"status":503,"cause":"TEST_RESPONSE"}`)) }
				}))
				defer server.Close()
				transport:=&policyAPITransport{failures:int32(tc.failures),base:server.Client().Transport}
				config:=DataRepository.NewConfiguration()
				config.SetBasePath(server.URL)
				config.SetHTTPClient(&http.Client{Transport:transport})
				service:=&nudrService{consumer:&Consumer{pcf:policyAPIApp{state:&pcfContext.PCFContext{}}},
					nfDataSubClients:map[string]*DataRepository.APIClient{server.URL:DataRepository.NewAPIClient(config)}}
				var problem *models.ProblemDetails
				var err error
				var available bool
				if endpoint=="am-data" {
					data,p,e:=service.GetAccessAndMobilityPolicyData(&pcfContext.UeContext{Supi:"imsi-208930100000021",UdrUri:server.URL})
					available,problem,err=data!=nil,p,e
				} else {
					data,p,e:=service.GetSessionManagementPolicyData(server.URL,"imsi-208930100000021",&models.Snssai{Sst:2,Sd:"000002"},"internet")
					available,problem,err=data!=nil,p,e
				}
				failed:=err!=nil || problem!=nil
				if failed!=tc.wantError || (!tc.wantError && !available) || int(transport.calls.Load())!=tc.calls || int(serverCalls.Load())!=tc.serverCalls {
					t.Fatalf("failed=%v err=%v problem=%v calls=%d serverCalls=%d; want failed=%v calls=%d serverCalls=%d",
						failed,err,problem,transport.calls.Load(),serverCalls.Load(),tc.wantError,tc.calls,tc.serverCalls)
				}
			})
		}
	}
}
