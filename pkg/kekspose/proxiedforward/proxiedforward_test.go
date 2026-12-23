package proxiedforward

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/scholzj/proksy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/httpstream"
)

func TestNewStreamConnWrapsStream(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	stream := &testStream{Conn: left, headers: http.Header{"Port": []string{"9092"}}}
	conn := newStreamConn(stream)

	assert.Equal(t, "stream", conn.LocalAddr().Network())
	assert.Equal(t, "9092", conn.LocalAddr().String())
	assert.Equal(t, "9092", conn.RemoteAddr().String())
	require.NoError(t, conn.SetDeadline(time.Now()))
	require.NoError(t, conn.SetReadDeadline(time.Now()))
	require.NoError(t, conn.SetWriteDeadline(time.Now()))

	go func() {
		_, _ = right.Write([]byte("ping"))
	}()

	buf := make([]byte, 4)
	_, err := io.ReadFull(conn, buf)
	require.NoError(t, err)
	assert.Equal(t, []byte("ping"), buf)
}

func TestEstablishBrokerConnWithoutTLSReturnsStream(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	stream := &testStream{Conn: left, headers: http.Header{"Port": []string{"9092"}}}
	conn, err := establishBrokerConn(stream, false)
	require.NoError(t, err)
	require.Same(t, stream, conn)

	go func() {
		_, _ = right.Write([]byte("pong"))
	}()

	buf := make([]byte, 4)
	_, err = io.ReadFull(conn, buf)
	require.NoError(t, err)
	assert.Equal(t, []byte("pong"), buf)
}

func TestEstablishBrokerConnWithTLS(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	cert := generateTestCertificate(t)
	serverErr := make(chan error, 1)
	go func() {
		server := tls.Server(right, &tls.Config{Certificates: []tls.Certificate{cert}})
		defer server.Close()

		if err := server.Handshake(); err != nil {
			serverErr <- err
			return
		}

		buf := make([]byte, 4)
		if _, err := io.ReadFull(server, buf); err != nil {
			serverErr <- err
			return
		}
		if string(buf) != "ping" {
			serverErr <- io.ErrUnexpectedEOF
			return
		}

		_, err := server.Write([]byte("pong"))
		serverErr <- err
	}()

	stream := &testStream{Conn: left, headers: http.Header{"Port": []string{"9093"}}}
	conn, err := establishBrokerConn(stream, true)
	require.NoError(t, err)

	_, err = conn.Write([]byte("ping"))
	require.NoError(t, err)

	buf := make([]byte, 4)
	_, err = io.ReadFull(conn, buf)
	require.NoError(t, err)
	assert.Equal(t, []byte("pong"), buf)
	require.NoError(t, <-serverErr)
}

type testStream struct {
	net.Conn
	headers http.Header
}

func (t *testStream) Reset() error {
	return nil
}

func (t *testStream) Headers() http.Header {
	return t.headers
}

func (t *testStream) Identifier() uint32 {
	return 0
}

func generateTestCertificate(t *testing.T) tls.Certificate {
	t.Helper()

	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}

	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)

	return tls.Certificate{
		Certificate: [][]byte{certificateDER},
		PrivateKey:  privateKey,
	}
}

var _ httpstream.Stream = (*testStream)(nil)

type setupStream struct {
	httpstream.Stream
	reset bool
}

func (s *setupStream) Reset() error              { s.reset = true; return nil }
func (s *setupStream) Close() error              { return nil }
func (s *setupStream) Read([]byte) (int, error)  { return 0, io.EOF }
func (s *setupStream) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

type setupConnection struct {
	httpstream.Connection
	first                   http.Header
	errorStream, dataStream *setupStream
}

func (c *setupConnection) CreateStream(h http.Header) (httpstream.Stream, error) {
	if c.first == nil {
		c.first = h
		return c.errorStream, nil
	}
	if c.dataStream == nil {
		return nil, io.ErrClosedPipe
	}
	return c.dataStream, nil
}
func (c *setupConnection) RemoveStreams(...httpstream.Stream) {}

func TestFailedStreamSetup(t *testing.T) {
	for _, data := range []*setupStream{nil, {}} {
		streams := &setupConnection{errorStream: &setupStream{}, dataStream: data}
		pf := ProxiedForwarder{streamConn: streams, useTLS: true}
		local, peer := net.Pipe()
		pf.handleConnection(local, ProxiedPort{Local: 50000, Remote: 9092})
		peer.Close()
		assert.Equal(t, "error", streams.first.Get("streamType"))
		assert.True(t, streams.errorStream.reset)
		if data != nil {
			assert.True(t, data.reset)
		}
	}
}

type listenerConnection struct{ httpstream.Connection }

func (listenerConnection) CloseChan() <-chan bool { return nil }

func TestGetPortsOnlyReturnsSuccessfulBindings(t *testing.T) {
	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer busy.Close()
	stop := make(chan struct{})
	close(stop)
	pf := &ProxiedForwarder{
		addresses: []listenAddress{{address: "127.0.0.1", protocol: "tcp4", failureMode: "any"}},
		ports:     []ProxiedPort{{Local: uint16(busy.Addr().(*net.TCPAddr).Port), Remote: 9092}, {Remote: 9093}},
		Ready:     make(chan struct{}), stopChan: stop, streamConn: listenerConnection{},
	}
	defer pf.Close()
	require.NoError(t, pf.forward())
	ports, err := pf.GetPorts()
	require.NoError(t, err)
	require.Len(t, ports, 1)
	require.Equal(t, uint16(9093), ports[0].Remote)
	require.NotZero(t, ports[0].Local)
	ports[0].Remote = 0
	again, err := pf.GetPorts()
	require.NoError(t, err)
	require.Equal(t, uint16(9093), again[0].Remote)
}

func TestPartialBindRollsBackListeners(t *testing.T) {
	pf := &ProxiedForwarder{streamConn: listenerConnection{}, addresses: []listenAddress{
		{address: "127.0.0.1", protocol: "tcp4", failureMode: "any"},
		{address: "127.0.0.1", protocol: "tcp4", failureMode: "any"},
	}}
	defer pf.Close()
	port := ProxiedPort{Remote: 9092}
	require.Error(t, pf.listenOnPort(&port))
	require.NotZero(t, port.Local)
	require.Empty(t, pf.listeners)
}

type recordingDialer struct{ called bool }

func (d *recordingDialer) Dial(...string) (httpstream.Connection, string, error) {
	d.called = true
	return nil, "", io.ErrClosedPipe
}

func TestForwarderStartup(t *testing.T) {
	ports := []string{"9092"}
	engine := proksy.NewEngine()
	dialer := &recordingDialer{}
	_, err := New(nil, ports, nil, nil, false, engine)
	assert.ErrorContains(t, err, "dialer")
	_, err = New(dialer, ports, nil, nil, false, nil)
	assert.ErrorContains(t, err, "engine")
	stop := make(chan struct{})
	close(stop)
	pf, err := New(dialer, ports, stop, nil, false, engine)
	require.NoError(t, err)
	assert.NoError(t, pf.ForwardPorts())
	assert.False(t, dialer.called)
	active, err := New(dialer, ports, nil, nil, false, engine)
	require.NoError(t, err)
	assert.ErrorIs(t, active.ForwardPorts(), io.ErrClosedPipe)
}

type disconnectedPod struct {
	httpstream.Connection
	closed chan bool
}

func (c disconnectedPod) CloseChan() <-chan bool { return c.closed }

func TestDisconnectedPodNeverSignalsReady(t *testing.T) {
	closed := make(chan bool)
	close(closed)
	pf := ProxiedForwarder{
		streamConn: disconnectedPod{closed: closed},
		addresses:  []listenAddress{{address: "127.0.0.1", protocol: "tcp4", failureMode: "any"}},
		ports:      []ProxiedPort{{Remote: 9092}}, Ready: make(chan struct{}),
	}
	defer pf.Close()
	require.ErrorIs(t, pf.forward(), ErrLostConnectionToPod)
	_, err := pf.GetPorts()
	require.ErrorContains(t, err, "listeners not ready")
}

func TestLocalhostCannotShareBrokerPortWithAnotherProcess(t *testing.T) {
	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer busy.Close()
	port := ProxiedPort{Local: uint16(busy.Addr().(*net.TCPAddr).Port), Remote: 9092}
	addresses, err := parseAddresses([]string{"localhost"})
	require.NoError(t, err)
	pf := ProxiedForwarder{streamConn: listenerConnection{}, addresses: addresses}
	defer pf.Close()
	require.Error(t, pf.listenOnPort(&port))
	require.Empty(t, pf.listeners)
}

// Like SPDY, Close only closes the write half. A pending read needs Reset.
type halfClosedStream struct {
	httpstream.Stream
	reading chan struct{}
	reset   chan struct{}
	once    sync.Once
}

func (s *halfClosedStream) Read([]byte) (int, error) {
	close(s.reading)
	<-s.reset
	return 0, io.EOF
}
func (s *halfClosedStream) Close() error                { return nil }
func (s *halfClosedStream) Reset() error                { s.once.Do(func() { close(s.reset) }); return nil }
func (s *halfClosedStream) Write(b []byte) (int, error) { return len(b), nil }
func (s *halfClosedStream) Headers() http.Header        { return http.Header{} }

type idleConnection struct {
	httpstream.Connection
	data *halfClosedStream
}

func (c idleConnection) CreateStream(h http.Header) (httpstream.Stream, error) {
	if h.Get("streamType") == "error" {
		return &setupStream{}, nil
	}
	return c.data, nil
}
func (c idleConnection) RemoveStreams(...httpstream.Stream) {}

func TestIdleStreamCancellation(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		t.Run(map[bool]string{false: "client disconnect", true: "shutdown during handshake"}[useTLS], func(t *testing.T) {
			data := &halfClosedStream{reading: make(chan struct{}), reset: make(chan struct{})}
			defer data.Reset()
			stop := make(chan struct{})
			pf := ProxiedForwarder{streamConn: idleConnection{data: data}, engine: proksy.NewEngine(), stopChan: stop, useTLS: useTLS}
			local, peer := net.Pipe()
			defer peer.Close()
			done := make(chan struct{})
			go func() { defer close(done); pf.handleConnection(local, ProxiedPort{Local: 50000, Remote: 9092}) }()
			select {
			case <-data.reading:
			case <-time.After(3 * time.Second):
				t.Fatal("stream did not start reading")
			}
			if useTLS {
				close(stop)
			} else {
				peer.Close()
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("pending read prevented shutdown")
			}
		})
	}
}
