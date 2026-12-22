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
	"bytes"

	"github.com/quickfixgo/quickfix/internal"
)

// The most that is kept of messages numbered ahead of the expected one while
// the gap before them is filled, on a connection we accepted. A counterparty
// that passes either is logged out: without a limit, one that never fills the
// gap fills our memory. A connection we opened has no limit: it is to a venue,
// whose replay after an outage may rightly pass it, and logging out would meet
// the same replay again.
const (
	maxStashedMessages = 2500
	maxStashedBytes    = 4 << 20
)

// stashFull reports whether keeping msg as number seqNum would pass a limit.
func stashFull(stash map[int]*Message, seqNum int, msg *Message) bool {
	count, size := 1, len(msg.Bytes())
	for n, m := range stash {
		if n != seqNum {
			count++
			size += len(m.Bytes())
		}
	}
	return count > maxStashedMessages || size > maxStashedBytes
}

type resendState struct {
	loggedOn
	messageStash          map[int]*Message
	currentResendRangeEnd int
	resendRangeEnd        int
}

func (s resendState) String() string { return "Resend" }

func (s resendState) Timeout(session *session, event internal.Event) (nextState sessionState) {
	nextState = inSession{}.Timeout(session, event)
	switch nextState.(type) {
	case inSession:
		nextState = s
	case pendingTimeout:
		// Wrap pendingTimeout in resend. prevents us falling back to inSession if recovering
		// from pendingTimeout.
		nextState = pendingTimeout{s}
	}

	return
}

func (s resendState) FixMsgIn(session *session, msg *Message) (nextState sessionState) {
	expectedBefore := session.store.NextTargetMsgSeqNum()
	nextState = inSession{}.FixMsgIn(session, msg)

	if !nextState.IsLoggedOn() {
		return
	}

	if sequenceResetWithoutAdvance(session, msg, nextState, expectedBefore) {
		session.log.OnEventf("SequenceReset left expected number at %v, ending resend and dropping %v stashed messages", expectedBefore, len(s.messageStash))
		return inSession{}
	}

	if s.currentResendRangeEnd != 0 && s.currentResendRangeEnd < session.store.NextTargetMsgSeqNum() {
		nextResendState, err := session.sendResendRequest(session.store.NextTargetMsgSeqNum(), s.resendRangeEnd)
		if err != nil {
			return handleStateError(session, err)
		}
		nextResendState.messageStash = s.messageStash
		return nextResendState
	}

	var gapFillFlag FIXBoolean
	if msg.Body.Has(tagGapFillFlag) {
		if err := msg.Body.GetField(tagGapFillFlag, &gapFillFlag); err != nil {
			return handleStateError(session, err)
		}
	}

	if bool(gapFillFlag) && s.currentResendRangeEnd != 0 && s.currentResendRangeEnd == session.store.NextTargetMsgSeqNum() {
		nextResendState, err := session.sendResendRequest(session.store.NextTargetMsgSeqNum(), s.resendRangeEnd)
		if err != nil {
			return handleStateError(session, err)
		}
		nextResendState.messageStash = s.messageStash
		return nextResendState
	}

	if s.resendRangeEnd >= session.store.NextTargetMsgSeqNum() {
		return s
	}

	for len(s.messageStash) > 0 {
		targetSeqNum := session.store.NextTargetMsgSeqNum()
		msg, ok := s.messageStash[targetSeqNum]
		if !ok {
			break
		}

		delete(s.messageStash, targetSeqNum)

		nextState = inSession{}.FixMsgIn(session, msg)
		if !nextState.IsLoggedOn() {
			return
		}
	}

	return
}

// sequenceResetWithoutAdvance reports whether msg is a SequenceReset that was accepted in sequence
// and left the expected number where it was. That is the counterparty saying it has nothing in the
// range we asked for, so the resend is over and anything stashed belongs to a numbering it has
// abandoned.
//
// How that happens: a scheduled reset (ResetSeqTime) sets our expected number to 1 while the
// counterparty still has a burst in flight numbered in the old sequence. The burst arrives as too
// high, we send a ResendRequest and stash it, and the counterparty, by then reset itself, answers
// with a gap fill from 1 to 1. Without this check resendRangeEnd, taken from the old numbering,
// keeps the session in resend state until the counterparty's new numbering climbs back to the
// stashed numbers. The stale burst is then replayed, the live messages behind it are rejected as
// too low, and the session is logged out.
func sequenceResetWithoutAdvance(session *session, msg *Message, nextState sessionState, expectedBefore int) bool {
	if _, accepted := nextState.(inSession); !accepted {
		return false
	}

	msgType, err := msg.Header.GetBytes(tagMsgType)
	if err != nil || !bytes.Equal(msgType, msgTypeSequenceReset) {
		return false
	}

	// A duplicate numbered below the expected number is ignored rather than accepted, and says
	// nothing about where the counterparty's sequence stands now.
	seqNum, err := msg.Header.GetInt(tagMsgSeqNum)
	if err != nil || seqNum < expectedBefore {
		return false
	}

	return session.store.NextTargetMsgSeqNum() <= expectedBefore
}
