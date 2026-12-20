package sink

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
)

func writeSelfSignedCert(t *testing.T, certPath, keyPath string, serial int64) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "gitlab-stream-test"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
}

func TestBuildTLSConfigReloadsRotatedClientCert(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "client.crt")
	keyPath := filepath.Join(dir, "client.key")

	// Missing files must fail fast at startup.
	if _, err := buildTLSConfig(config.NATSTLSConfig{
		Enabled:  true,
		CertFile: certPath,
		KeyFile:  keyPath,
	}); err == nil {
		t.Fatal("expected buildTLSConfig to fail fast when cert/key files are missing")
	}

	writeSelfSignedCert(t, certPath, keyPath, 1001)
	tlsCfg, err := buildTLSConfig(config.NATSTLSConfig{
		Enabled:  true,
		CertFile: certPath,
		KeyFile:  keyPath,
	})
	if err != nil {
		t.Fatalf("buildTLSConfig failed: %v", err)
	}
	if len(tlsCfg.Certificates) != 0 {
		t.Fatalf("expected static tlsCfg.Certificates to be empty when GetClientCertificate is used")
	}
	if tlsCfg.GetClientCertificate == nil {
		t.Fatal("expected GetClientCertificate callback to be configured")
	}

	// First handshake sees serial 1001.
	c1, err := tlsCfg.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("first GetClientCertificate failed: %v", err)
	}
	parsed1, err := x509.ParseCertificate(c1.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert 1: %v", err)
	}
	if parsed1.SerialNumber.Int64() != 1001 {
		t.Fatalf("first cert serial = %d, want 1001", parsed1.SerialNumber.Int64())
	}

	// Rotate client certificate on disk (e.g. 24h step-ca renewal) and verify next handshake reloads it.
	writeSelfSignedCert(t, certPath, keyPath, 2002)
	c2, err := tlsCfg.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("second GetClientCertificate failed: %v", err)
	}
	parsed2, err := x509.ParseCertificate(c2.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert 2: %v", err)
	}
	if parsed2.SerialNumber.Int64() != 2002 {
		t.Fatalf("rotated cert serial = %d, want 2002", parsed2.SerialNumber.Int64())
	}
}

type fakePublisher struct {
	msgs []*nats.Msg
	err  error
}

func (f *fakePublisher) PublishMsg(_ context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.msgs = append(f.msgs, msg)
	if f.err != nil {
		return nil, f.err
	}
	return &jetstream.PubAck{Stream: "GITLAB", Sequence: uint64(len(f.msgs))}, nil
}

func TestNATSSinkPublishEmitsProducerSpanAndInjectsW3CHeaders(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	pub := &fakePublisher{}
	s := &NATSSink{js: pub}

	ev := event.New(event.BuildParams{
		ID:          "evt-123",
		SourceURL:   "https://gitlab.example",
		SourceKind:  "registry",
		NATSSubject: "gitlab.so.aether.registry.push",
		Type:        "gitlab.registry.push",
		CESubject:   "so/aether:latest",
		Time:        time.Date(2026, 12, 13, 6, 0, 0, 0, time.UTC),
		Domain:      "registry",
		Verb:        "push",
	})

	parentCtx, parentSpan := tp.Tracer("test").Start(context.Background(), "POST /registry", trace.WithSpanKind(trace.SpanKindServer))
	if err := s.Publish(parentCtx, ev); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	parentSpan.End()

	if len(pub.msgs) != 1 {
		t.Fatalf("expected 1 published NATS msg, got %d", len(pub.msgs))
	}
	spans := exp.GetSpans()
	var prod *tracetest.SpanStub
	for i := range spans {
		if spans[i].SpanKind == trace.SpanKindProducer {
			prod = &spans[i]
			break
		}
	}
	if prod == nil {
		t.Fatalf("expected PRODUCER span, got %+v", spans)
	}
	if prod.Name != "publish registry.push" {
		t.Errorf("producer span name = %q, want %q", prod.Name, "publish registry.push")
	}
	if prod.SpanContext.TraceID() != parentSpan.SpanContext().TraceID() {
		t.Errorf("producer traceID = %s, want parent %s", prod.SpanContext.TraceID(), parentSpan.SpanContext().TraceID())
	}
	if prod.Parent.SpanID() != parentSpan.SpanContext().SpanID() {
		t.Errorf("producer parentSpanID = %s, want %s", prod.Parent.SpanID(), parentSpan.SpanContext().SpanID())
	}

	gotTP := pub.msgs[0].Header.Get("traceparent")
	wantTP := "00-" + prod.SpanContext.TraceID().String() + "-" + prod.SpanContext.SpanID().String() + "-01"
	if gotTP != wantTP {
		t.Errorf("NATS message traceparent = %q, want %q", gotTP, wantTP)
	}

	// Verify publish error marks the PRODUCER span with Error status.
	exp.Reset()
	failSink := &NATSSink{js: &fakePublisher{err: errors.New("nats unavailable")}}
	if err := failSink.Publish(context.Background(), ev); err == nil {
		t.Fatal("expected Publish error")
	}
	errSpans := exp.GetSpans()
	if len(errSpans) != 1 || errSpans[0].Status.Code != codes.Error {
		t.Fatalf("expected 1 error span, got %+v", errSpans)
	}
}
