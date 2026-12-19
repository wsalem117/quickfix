// Copyright (c) quickfixengine.org  All rights reserved.
//
// This file may be distributed under the terms of the quickfixengine.org
// license as defined by quickfixengine.org and appearing in the file
// LICENSE included in the packaging of this file.
//
// This file is provided AS IS with NO WARRANTY OF ANY KIND, INCLUDING
// THE WARRANTY OF DESIGN, MERCHANTABILITY AND FITNESS FOR A
// PARTICULAR PURPOSE.
//
// See http://www.quickfixengine.org/LICENSE for licensing information.
//
// Contact ask@quickfixengine.org if any conditions of this licensing
// are not clear to you.

package quickfix

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quickfixgo/quickfix/config"
)

// silentPeer accepts connections and never answers. It reports each accepted
// connection on opened and each one the peer closed on closed.
func silentPeer(t *testing.T) (addr string, opened, closed chan struct{}) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	opened, closed = make(chan struct{}, 100), make(chan struct{}, 100)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			opened <- struct{}{}
			go func() {
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
				closed <- struct{}{}
			}()
		}
	}()
	return l.Addr().String(), opened, closed
}

func startTLSInitiator(t *testing.T, addr, target, logonTimeout string) *Initiator {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	settings := NewSettings()
	g := settings.GlobalSettings()
	g.Set(config.BeginString, BeginStringFIX44)
	g.Set(config.SenderCompID, "CLIENT")
	g.Set(config.HeartBtInt, "30")
	g.Set(config.SocketConnectHost, host)
	g.Set(config.SocketConnectPort, port)
	g.Set(config.SocketUseSSL, "Y")
	g.Set(config.LogonTimeout, logonTimeout)
	g.Set(config.ReconnectInterval, "1")
	s := NewSessionSettings()
	s.Set(config.TargetCompID, target)
	_, err = settings.AddSession(s)
	require.NoError(t, err)
	i, err := NewInitiator(handshakeTestApp{}, NewMemoryStoreFactory(), settings, NewNullLogFactory())
	require.NoError(t, err)
	require.NoError(t, i.Start())
	return i
}

type handshakeTestApp struct{}

func (handshakeTestApp) OnCreate(SessionID)                               {}
func (handshakeTestApp) OnLogon(SessionID)                                {}
func (handshakeTestApp) OnLogout(SessionID)                               {}
func (handshakeTestApp) ToAdmin(*Message, SessionID)                      {}
func (handshakeTestApp) ToApp(*Message, SessionID) error                  { return nil }
func (handshakeTestApp) FromAdmin(*Message, SessionID) MessageRejectError { return nil }
func (handshakeTestApp) FromApp(*Message, SessionID) MessageRejectError   { return nil }

func waitFor(t *testing.T, what string, c <-chan struct{}) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestInitiatorStopDuringTLSHandshake(t *testing.T) {
	addr, opened, closed := silentPeer(t)
	i := startTLSInitiator(t, addr, "SILENTSTOP", "3600")
	waitFor(t, "the connection", opened)

	stopped := make(chan struct{})
	go func() { i.Stop(); close(stopped) }()
	waitFor(t, "Stop to return", stopped)
	waitFor(t, "the connection to close", closed)
}

func TestInitiatorReconnectsAfterSilentTLSHandshake(t *testing.T) {
	addr, opened, closed := silentPeer(t)
	i := startTLSInitiator(t, addr, "SILENTRETRY", "1")
	waitFor(t, "the first connection", opened)
	waitFor(t, "the first connection to close", closed)
	waitFor(t, "a second attempt", opened)

	stopped := make(chan struct{})
	go func() { i.Stop(); close(stopped) }()
	waitFor(t, "Stop to return", stopped)
}
