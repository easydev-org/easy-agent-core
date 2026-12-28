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
// check, idempotency and error path as the NATS path (legacy path: no
// account id, role resolved from the deprecated RoleStore).
func (s *Server) Dispatch(caller Caller, callID, resourceType, resourceID, method string, args json.RawMessage, idemKey string, deadlineMS int) ResultPayload {
	return s.DispatchAccount(caller, callID, "", resourceType, resourceID, method, args, idemKey, deadlineMS)
}

// DispatchAccount is Dispatch with the core-injected account id: role checks
// resolve against the account's resource list (the AccountStore), exactly like
// a NATS invoke published by core.
func (s *Server) DispatchAccount(caller Caller, callID, accountID, resourceType, resourceID, method string, args json.RawMessage, idemKey string, deadlineMS int) ResultPayload {
	env := Envelope{Protocol: Version, Type: TypeInvoke, MsgID: newID(), TS: nowRFC3339(),
		ServiceID: s.svc.ServiceID, CallID: callID, Caller: &caller}
	p := InvokePayload{ResourceType: resourceType, ResourceID: resourceID, Method: method, AccountID: accountID, Lang: "en", Args: args,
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

// DispatchLang is Dispatch with an explicit per-call language (tests for ctx.T
// / manifest localization through the invoke path).
func (s *Server) DispatchLang(caller Caller, callID, accountID, lang, resourceType, resourceID, method string, args json.RawMessage, idemKey string, deadlineMS int) ResultPayload {
	env := Envelope{Protocol: Version, Type: TypeInvoke, MsgID: newID(), TS: nowRFC3339(),
		ServiceID: s.svc.ServiceID, CallID: callID, Caller: &caller}
	p := InvokePayload{ResourceType: resourceType, ResourceID: resourceID, Method: method, AccountID: accountID, Lang: lang, Args: args,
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
