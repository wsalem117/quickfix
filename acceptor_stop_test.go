package quickfix

import (
	"crypto/tls"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quickfixgo/quickfix/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventLog keeps the global log's events.
type eventLog struct {
	nullLog
	mu     sync.Mutex
	events []string
}

func (l *eventLog) Create() (Log, error)                    { return l, nil }
func (l *eventLog) CreateSessionLog(SessionID) (Log, error) { return nullLog{}, nil }
func (l *eventLog) OnEvent(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, s)
}
func (l *eventLog) OnEventf(f string, _ ...interface{}) { l.OnEvent(f) }

// signalingListener says when it has handed a connection over.
type signalingListener struct {
	net.Listener
	accepted chan struct{}
}

func (l signalingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepted <- struct{}{}
	}
	return c, err
}

// A connection accepted before Stop may send its logon after it. Its dynamic
// session then has nobody to run it: Stop must not have closed what it is
// handed over on.
func TestAcceptorStopBeforeADynamicSessionLogsOn(t *testing.T) {
	settings := NewSettings()
	settings.GlobalSettings().Set(config.DynamicSessions, "Y")
	settings.GlobalSettings().Set(config.SocketAcceptPort, "0")
	static := NewSessionSettings()
	static.Set(config.BeginString, BeginStringFIX44)
	static.Set(config.SenderCompID, "STOPACC")
	static.Set(config.TargetCompID, "STATIC")
	_, err := settings.AddSession(static)
	require.NoError(t, err)

	log := &eventLog{}
	acc, err := NewAcceptor(&MockApp{}, NewMemoryStoreFactory(), settings, log)
	require.NoError(t, err)
	listener := signalingListener{accepted: make(chan struct{}, 1)}
	acc.SetNewListenerCallback(func(string, *tls.Config) (net.Listener, error) {
		inner, err := net.Listen("tcp", "127.0.0.1:0")
		listener.Listener = inner
		return listener, err
	})
	require.NoError(t, acc.Start())
	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	<-listener.accepted

	acc.Stop()

	logon := NewMessage()
	logon.Header.SetString(tagBeginString, BeginStringFIX44)
	logon.Header.SetString(tagMsgType, "A")
	logon.Header.SetString(tagSenderCompID, "LATE")
	logon.Header.SetString(tagTargetCompID, "STOPACC")
	logon.Header.SetInt(tagMsgSeqNum, 1)
	logon.Header.SetField(tagSendingTime, FIXUTCTimestamp{Time: time.Now()})
	logon.Body.SetInt(tagHeartBtInt, 30)
	_, err = conn.Write([]byte(logon.String()))
	require.NoError(t, err)

	// The acceptor closes the connection when it is done with it.
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, err = io.ReadAll(conn)
	require.NoError(t, err)

	log.mu.Lock()
	defer log.mu.Unlock()
	assert.NotContains(t, strings.Join(log.events, "\n"), "Panic")
	_, left := lookupSession(SessionID{BeginString: BeginStringFIX44, SenderCompID: "STOPACC", TargetCompID: "LATE"})
	assert.False(t, left, "the session nobody ran is still registered")
}
