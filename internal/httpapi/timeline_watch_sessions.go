package httpapi

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"
)

type timelineWatchPending struct {
	window        *timelineWatchWindow
	from, through uint64
	limit         uint64
	repair        int
}

type timelineWatchSession struct {
	id             string
	filter         [32]byte
	window         *timelineWatchWindow
	pending        *timelineWatchPending
	next, revision uint64
	memory         queryReservation

	// These fields are protected by the registry mutex. A busy request
	// exclusively owns the windows and their progress.
	deadline time.Time
	timer    *time.Timer
	busy     bool
	claimed  bool
	retired  bool
}

func (s *timelineWatchSession) close() {
	if s.window != nil {
		s.window.close()
	}
	if s.pending != nil && s.pending.window != nil {
		s.pending.window.close()
	}
	s.memory.release()
}

type timelineWatchSessions struct {
	mu     sync.Mutex
	live   map[string]*timelineWatchSession
	closed bool
}

func (s *timelineWatchSessions) put(session *timelineWatchSession) error {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	session.id = hex.EncodeToString(token[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrQueryCapacityExhausted
	}
	if len(s.live) == maxQueryCaptures {
		// Unclaimed baselines are a cache for pages that may enable Watch.
		var oldest *timelineWatchSession
		for _, candidate := range s.live {
			if !candidate.claimed && !candidate.busy && (oldest == nil || candidate.deadline.Before(oldest.deadline)) {
				oldest = candidate
			}
		}
		if oldest == nil {
			return ErrQueryCapacityExhausted
		}
		s.removeLocked(oldest)
	}
	if s.live == nil {
		s.live = make(map[string]*timelineWatchSession)
	}
	s.live[session.id] = session
	s.scheduleLocked(session)
	return nil
}

func (s *timelineWatchSessions) scheduleLocked(session *timelineWatchSession) {
	session.deadline = time.Now().Add(queryCaptureLifetime)
	session.timer = time.AfterFunc(queryCaptureLifetime, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.live[session.id] == session && !session.busy && !time.Now().Before(session.deadline) {
			s.removeLocked(session)
		}
	})
}

func (s *timelineWatchSessions) acquire(id string, filter [32]byte) (*timelineWatchSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.live[id]
	if s.closed || session == nil || session.retired {
		return nil, ErrCaptureExpired
	}
	if session.filter != filter {
		return nil, errTimelineWatchToken
	}
	if session.busy {
		return nil, ErrQueryCapacityExhausted
	}
	if !time.Now().Before(session.deadline) {
		s.removeLocked(session)
		return nil, ErrCaptureExpired
	}
	session.timer.Stop()
	session.busy, session.claimed = true, true
	return session, nil
}

func (s *timelineWatchSessions) done(session *timelineWatchSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session.busy = false
	if session.retired {
		s.removeLocked(session)
	} else {
		s.scheduleLocked(session)
	}
}

func (s *timelineWatchSessions) retire(id string, filter [32]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session := s.live[id]; session != nil {
		if session.filter != filter {
			return errTimelineWatchToken
		}
		s.retireLocked(session)
	}
	return nil
}

func (s *timelineWatchSessions) retireLocked(session *timelineWatchSession) {
	session.retired = true
	if !session.busy {
		s.removeLocked(session)
	}
}

func (s *timelineWatchSessions) removeLocked(session *timelineWatchSession) {
	delete(s.live, session.id)
	session.timer.Stop()
	session.close()
}

func (s *timelineWatchSessions) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, session := range s.live {
		s.retireLocked(session)
	}
}
