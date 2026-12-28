// Package nftrace adds in-process OpenTelemetry tracing to the pinned free5GC
// network functions. instrument.py injects the calls.
//
// Attributes never hold paths, addresses, subscriber identifiers, payloads or
// error text.
package nftrace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jtolds/gls"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Init exports spans as service free5gc-<nf> when an OTLP endpoint is set in the
// environment. The returned func flushes them. Without an endpoint no span is
// recorded, but incoming trace context is still passed on.
func Init(nf string) func() {
	disabled := func() {}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return disabled
	}
	exporter, err := otlptracehttp.New(context.Background())
	if err != nil {
		log.Print("nftrace: exporter setup failed, tracing is disabled")
		return disabled
	}
	attributes := []attribute.KeyValue{attribute.String("service.name", "free5gc-"+nf)}
	if pod := os.Getenv("CITYVERSE_NF_POD"); pod != "" {
		attributes = append(attributes, attribute.String("service.instance.id", pod), attribute.String("k8s.pod.name", pod))
	}
	// The batcher drops spans when its queue is full; it never blocks the NF.
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(attributes...)),
	)
	otel.SetTracerProvider(provider)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if provider.Shutdown(ctx) != nil {
			log.Print("nftrace: final span flush failed")
		}
	}
}

var (
	tracer = otel.Tracer("cityverse.local/nftrace")
	w3c    = propagation.TraceContext{}
	// free5GC discards request contexts, so the current span follows the goroutine.
	scopes = gls.NewContextManager()
)

type scopeKey struct{}

// scope belongs to one goroutine; Enter changes its span in place.
type scope struct{ span trace.Span }

func current() *scope {
	value, _ := scopes.GetValue(scopeKey{})
	s, _ := value.(*scope)
	return s
}

func run(span trace.Span, f func()) {
	scopes.SetValues(gls.Values{scopeKey{}: &scope{span}}, f)
}

// parented adds the goroutine's span to a context that has none of its own.
func parented(ctx context.Context) context.Context {
	if s := current(); s != nil && !trace.SpanContextFromContext(ctx).IsValid() {
		return trace.ContextWithSpanContext(ctx, s.span.SpanContext())
	}
	return ctx
}

func fail(span trace.Span, failed bool) {
	if failed {
		span.SetStatus(codes.Error, "")
	}
}

func method(value string) string {
	switch value {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return value
	}
	return "_OTHER"
}

// Engine adds the server span middleware. Call it before routes are registered.
func Engine(engine *gin.Engine) *gin.Engine {
	engine.Use(func(c *gin.Context) {
		verb, route := method(c.Request.Method), c.FullPath() // the route template, never the path
		ctx := w3c.Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		ctx, span := tracer.Start(ctx, strings.TrimSpace(verb+" "+route),
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(attribute.String("http.request.method", verb), attribute.String("http.route", route)))
		defer span.End()
		c.Request = c.Request.WithContext(ctx)
		run(span, c.Next)
		status := c.Writer.Status()
		span.SetAttributes(attribute.Int("http.response.status_code", status))
		fail(span, status >= http.StatusInternalServerError)
	})
	return engine
}

// Only a 3GPP service name is taken from an outbound path.
var sbiService = regexp.MustCompile(`^/(n[a-z0-9]+-[a-z0-9-]+)(/|$)`)

// Do sends a request inside a client span and injects traceparent.
func Do(request *http.Request, send func(*http.Request) (*http.Response, error)) (*http.Response, error) {
	verb := method(request.Method)
	name := verb
	if match := sbiService.FindStringSubmatch(request.URL.Path); match != nil {
		name += " " + match[1]
	}
	ctx, span := tracer.Start(parented(request.Context()), name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("http.request.method", verb)))
	defer span.End()
	request = request.Clone(ctx)
	w3c.Inject(ctx, propagation.HeaderCarrier(request.Header))
	response, err := send(request)
	if response != nil {
		span.SetAttributes(attribute.Int("http.response.status_code", response.StatusCode))
	}
	fail(span, err != nil || response != nil && response.StatusCode >= http.StatusBadRequest)
	return response, err
}

// Get is client.Get through Do.
func Get(client *http.Client, url string) (*http.Response, error) {
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return Do(request, client.Do)
}

// Receive handles one inbound NGAP message as a root server span.
func Receive(handle func()) {
	_, span := tracer.Start(context.Background(), "NGAP", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()
	run(span, handle)
}

// Serve handles one non-HTTP request as a server span under the caller's traceparent, if any.
func Serve(name, traceparent string, handle func() error) {
	ctx := w3c.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent})
	_, span := tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()
	run(span, func() { fail(span, handle() != nil) })
}

// Message names the current NGAP span after the decoded message's Go type.
func Message(decoded any) {
	s := current()
	if s == nil {
		return
	}
	name := fmt.Sprintf("%T", decoded)
	name = name[strings.LastIndexByte(name, '.')+1:]
	s.span.SetName("NGAP " + name)
	s.span.SetAttributes(attribute.String("cityverse.ngap.message", name))
}

// Enter starts a child of the current span: defer nftrace.Enter(name)().
func Enter(name string) func() {
	s := current()
	if s == nil {
		return func() {}
	}
	parent := s.span
	_, span := tracer.Start(trace.ContextWithSpan(context.Background(), parent), name)
	s.span = span
	return func() {
		s.span = parent
		span.End()
	}
}

// Link identifies a span that a later one can point to.
type Link = trace.SpanContext

// PFCP carries no trace context. Both ends record the same type and sequence,
// and the same datagram digest wherever the wire bytes are at hand.
func pfcpSpan(ctx context.Context, name string, kind trace.SpanKind, messageType uint8, sequence uint32,
	datagram []byte, links []Link,
) trace.Span {
	attributes := []attribute.KeyValue{
		attribute.Int("pfcp.message_type", int(messageType)),
		attribute.Int64("pfcp.sequence_number", int64(sequence)),
		attribute.String("cityverse.pfcp.correlation", fmt.Sprintf("%d/%d", messageType, sequence)),
	}
	if len(datagram) > 0 {
		digest := sha256.Sum256(datagram)
		attributes = append(attributes,
			attribute.String("cityverse.pfcp.datagram_sha256", hex.EncodeToString(digest[:16])))
	}
	options := []trace.SpanStartOption{trace.WithSpanKind(kind), trace.WithAttributes(attributes...)}
	for _, link := range links {
		if link.IsValid() {
			options = append(options, trace.WithLinks(trace.Link{SpanContext: link}))
		}
	}
	_, span := tracer.Start(ctx, name, options...)
	return span
}

// PFCPRequest covers a request until send returns its response or error.
func PFCPRequest[T any](messageType uint8, sequence uint32, datagram []byte, send func() (T, error)) (T, error) {
	span := pfcpSpan(parented(context.Background()), "PFCP request", trace.SpanKindClient,
		messageType, sequence, datagram, nil)
	defer span.End()
	response, err := send()
	fail(span, err != nil)
	return response, err
}

// PFCPSend covers a request whose response arrives separately.
func PFCPSend(messageType uint8, sequence uint32, datagram []byte, send func() error) (Link, error) {
	span := pfcpSpan(parented(context.Background()), "PFCP send", trace.SpanKindProducer,
		messageType, sequence, datagram, nil)
	defer span.End()
	err := send()
	fail(span, err != nil)
	return span.SpanContext(), err
}

// PFCPHandle covers the handling of a received message.
func PFCPHandle(messageType uint8, sequence uint32, datagram []byte, handle func(), links ...Link) {
	span := pfcpSpan(context.Background(), "PFCP handle", trace.SpanKindServer,
		messageType, sequence, datagram, links)
	defer span.End()
	run(span, handle)
}

// carry captures the caller's span for work that runs on another goroutine.
func carry() func(func()) {
	s := current()
	if s == nil {
		return func(f func()) { f() }
	}
	span := s.span
	return func(f func()) { run(span, f) }
}

// CarryN wraps the function of a go statement, so that
// `go f(a, b)` becomes `go nftrace.Carry2(f)(a, b)` with unchanged evaluation order.

func Carry0(f func()) func() {
	in := carry()
	return func() { in(f) }
}

func Carry1[A any](f func(A)) func(A) {
	in := carry()
	return func(a A) { in(func() { f(a) }) }
}

func Carry2[A, B any](f func(A, B)) func(A, B) {
	in := carry()
	return func(a A, b B) { in(func() { f(a, b) }) }
}

func Carry3[A, B, C any](f func(A, B, C)) func(A, B, C) {
	in := carry()
	return func(a A, b B, c C) { in(func() { f(a, b, c) }) }
}

func Carry4[A, B, C, D any](f func(A, B, C, D)) func(A, B, C, D) {
	in := carry()
	return func(a A, b B, c C, d D) { in(func() { f(a, b, c, d) }) }
}

func Carry5[A, B, C, D, E any](f func(A, B, C, D, E)) func(A, B, C, D, E) {
	in := carry()
	return func(a A, b B, c C, d D, e E) { in(func() { f(a, b, c, d, e) }) }
}
