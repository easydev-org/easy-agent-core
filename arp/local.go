package arp

import "encoding/json"

// NewLocalServer creates a server that runs handlers without NATS (tests).
// out receives every emitted envelope kind (ack/progress/result/event).
func NewLocalServer(svc *Service, opt Options, out func(kind string, env Envelope, payload any)) *Server {
	s := NewServer(svc, opt)
	s.local = true
	s.localOut = out
	return s
}

// Service exposes the underlying service definition.
func (s *Server) Service() *Service { return s.svc }

// Dispatch runs one invoke synchronously through the same validation, role
// check, idempotency and error path as the NATS path.
func (s *Server) Dispatch(caller Caller, callID, resourceType, resourceID, method string, args json.RawMessage, idemKey string, deadlineMS int) ResultPayload {
	env := Envelope{Protocol: Version, Type: TypeInvoke, MsgID: newID(), TS: nowRFC3339(),
		ServiceID: s.svc.ServiceID, CallID: callID, Caller: &caller}
	p := InvokePayload{ResourceType: resourceType, ResourceID: resourceID, Method: method, Args: args,
		IdempotencyKey: idemKey, DeadlineMS: deadlineMS}
	var captured *ResultPayload
	prev := s.localOut
	s.localOut = func(kind string, e Envelope, payload any) {
		if kind == "result" {
			if rp, ok := payload.(ResultPayload); ok {
				cp := rp
				captured = &cp
			}
		}
		if prev != nil {
			prev(kind, e, payload)
		}
	}
	s.execute(env, p)
	s.localOut = prev
	if captured != nil {
		return *captured
	}
	return ResultPayload{OK: false, Error: NewError(ErrInternal, "no result produced", nil)}
}
